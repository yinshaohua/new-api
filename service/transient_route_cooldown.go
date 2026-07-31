package service

import (
	"fmt"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/pkg/cachex"
	"github.com/gin-gonic/gin"
)

const (
	// Redis keys use new-api:transient_route_cooldown:v1:<route-sha1> and are
	// safe to remove by that prefix when this short-lived patch is retired.
	transientRouteCooldownNamespace  = "new-api:transient_route_cooldown:v1"
	transientRouteCooldownTTL        = 30 * time.Second
	transientRouteCooldownMaxEntries = 10_000
	ginKeySuppressAffinityRecord     = "channel_affinity_suppress_record"
)

type routeCooldownRemote interface {
	Get(key string) (int, bool, error)
	SetWithTTL(key string, value int, ttl time.Duration) error
}

type routeCooldownStore struct {
	mu       sync.Mutex
	expires  map[string]time.Time
	now      func() time.Time
	remote   func() routeCooldownRemote
	maxItems int
}

func newRouteCooldownStore(now func() time.Time, remote func() routeCooldownRemote, maxItems int) *routeCooldownStore {
	return &routeCooldownStore{
		expires:  make(map[string]time.Time),
		now:      now,
		remote:   remote,
		maxItems: maxItems,
	}
}

func (s *routeCooldownStore) mark(key string, ttl time.Duration) {
	if s == nil || key == "" || ttl <= 0 {
		return
	}
	now := s.now()
	s.mu.Lock()
	for existingKey, expiresAt := range s.expires {
		if !expiresAt.After(now) {
			delete(s.expires, existingKey)
		}
	}
	if s.maxItems > 0 && len(s.expires) >= s.maxItems {
		var oldestKey string
		var oldestExpiry time.Time
		for existingKey, expiresAt := range s.expires {
			if oldestKey == "" || expiresAt.Before(oldestExpiry) {
				oldestKey = existingKey
				oldestExpiry = expiresAt
			}
		}
		delete(s.expires, oldestKey)
	}
	s.expires[key] = now.Add(ttl)
	s.mu.Unlock()

	if s.remote == nil {
		return
	}
	remote := s.remote()
	if remote == nil {
		return
	}
	if err := remote.SetWithTTL(key, 1, ttl); err != nil {
		common.SysError(fmt.Sprintf("transient route cooldown redis set failed: key=%s, err=%v", key, err))
	}
}

func (s *routeCooldownStore) contains(key string) bool {
	if s == nil || key == "" {
		return false
	}
	now := s.now()
	s.mu.Lock()
	expiresAt, found := s.expires[key]
	if found && !expiresAt.After(now) {
		delete(s.expires, key)
		found = false
	}
	s.mu.Unlock()
	if found {
		return true
	}

	if s.remote == nil {
		return false
	}
	remote := s.remote()
	if remote == nil {
		return false
	}
	_, found, err := remote.Get(key)
	if err != nil {
		common.SysError(fmt.Sprintf("transient route cooldown redis get failed: key=%s, err=%v", key, err))
		return false
	}
	return found
}

var (
	transientRouteCooldownRemoteOnce  sync.Once
	transientRouteCooldownRemoteCache *cachex.HybridCache[int]
	transientRouteCooldowns           = newRouteCooldownStore(time.Now, getTransientRouteCooldownRemote, transientRouteCooldownMaxEntries)
)

func getTransientRouteCooldownRemote() routeCooldownRemote {
	if !common.RedisEnabled || common.RDB == nil {
		return nil
	}
	transientRouteCooldownRemoteOnce.Do(func() {
		transientRouteCooldownRemoteCache = cachex.NewHybridCache[int](cachex.HybridCacheConfig[int]{
			Namespace:  cachex.Namespace(transientRouteCooldownNamespace),
			Redis:      common.RDB,
			RedisCodec: cachex.IntCodec{},
			RedisEnabled: func() bool {
				return common.RedisEnabled && common.RDB != nil
			},
		})
	})
	return transientRouteCooldownRemoteCache
}

func transientRouteKey(channelID int, modelName, requestPath string, stream bool) string {
	if channelID <= 0 || modelName == "" || requestPath == "" {
		return ""
	}
	route := fmt.Sprintf("%d\n%s\n%s\n%t", channelID, modelName, requestPath, stream)
	return common.Sha1([]byte(route))
}

func IsTransientRouteCooling(c *gin.Context, channelID int, modelName string) bool {
	requestPath := ""
	if c != nil && c.Request != nil && c.Request.URL != nil {
		requestPath = c.Request.URL.Path
	}
	stream := c != nil && common.GetContextKeyBool(c, constant.ContextKeyIsStream)
	return transientRouteCooldowns.contains(transientRouteKey(channelID, modelName, requestPath, stream))
}

// MarkTransientRouteFailure clears the active affinity and excludes only this
// channel/model/endpoint/stream route for one short cooldown window.
func MarkTransientRouteFailure(c *gin.Context, channelID int, modelName string) {
	if c == nil {
		return
	}
	requestPath := ""
	if c.Request != nil && c.Request.URL != nil {
		requestPath = c.Request.URL.Path
	}
	stream := common.GetContextKeyBool(c, constant.ContextKeyIsStream)
	key := transientRouteKey(channelID, modelName, requestPath, stream)
	if key == "" {
		return
	}
	c.Set(ginKeySuppressAffinityRecord, true)
	ClearCurrentChannelAffinityCache(c)
	transientRouteCooldowns.mark(key, transientRouteCooldownTTL)
}
