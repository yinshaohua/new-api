package service

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type routeCooldownRemoteStub struct {
	getErr error
	setErr error
	found  bool
}

func (s *routeCooldownRemoteStub) Get(string) (int, bool, error) {
	return 1, s.found, s.getErr
}

func (s *routeCooldownRemoteStub) SetWithTTL(string, int, time.Duration) error {
	return s.setErr
}

func TestRouteCooldownStoreExpiresWithoutSleep(t *testing.T) {
	now := time.Date(2026, time.July, 31, 12, 0, 0, 0, time.UTC)
	store := newRouteCooldownStore(func() time.Time { return now }, nil, 10)

	store.mark("route-a", 30*time.Second)
	assert.True(t, store.contains("route-a"))

	now = now.Add(30 * time.Second)
	assert.False(t, store.contains("route-a"))
}

func TestRouteCooldownStoreKeepsMemoryFallbackWhenRedisUnavailable(t *testing.T) {
	now := time.Date(2026, time.July, 31, 12, 0, 0, 0, time.UTC)
	remote := &routeCooldownRemoteStub{
		getErr: errors.New("redis unavailable"),
		setErr: errors.New("redis unavailable"),
	}
	store := newRouteCooldownStore(func() time.Time { return now }, func() routeCooldownRemote {
		return remote
	}, 10)

	store.mark("route-a", 30*time.Second)
	assert.True(t, store.contains("route-a"))

	now = now.Add(30 * time.Second)
	assert.False(t, store.contains("route-a"))
}

func TestTransientRouteKeyScopesChannelModelEndpointAndStream(t *testing.T) {
	base := transientRouteKey(5, "gpt-5.1", "/v1/responses", true)
	require.NotEmpty(t, base)
	assert.NotEqual(t, base, transientRouteKey(6, "gpt-5.1", "/v1/responses", true))
	assert.NotEqual(t, base, transientRouteKey(5, "gpt-5.2", "/v1/responses", true))
	assert.NotEqual(t, base, transientRouteKey(5, "gpt-5.1", "/v1/chat/completions", true))
	assert.NotEqual(t, base, transientRouteKey(5, "gpt-5.1", "/v1/responses", false))
}

func TestMarkTransientRouteFailureClearsAndDoesNotRestoreAffinity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cacheKeySuffix := fmt.Sprintf("codex cli trace:default:capacity-%d", time.Now().UnixNano())
	cacheKeyFull := channelAffinityCacheNamespace + ":" + cacheKeySuffix
	cache := getChannelAffinityCache()
	require.NoError(t, cache.SetWithTTL(cacheKeySuffix, 5, time.Minute))
	t.Cleanup(func() {
		_, _ = cache.DeleteMany([]string{cacheKeySuffix})
	})

	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	common.SetContextKey(ctx, constant.ContextKeyIsStream, true)
	setChannelAffinityContext(ctx, channelAffinityMeta{
		CacheKey:   cacheKeyFull,
		TTLSeconds: 60,
		RuleName:   "codex cli trace",
		SkipRetry:  true,
		ModelName:  "gpt-5.1",
	})

	MarkTransientRouteFailure(ctx, 5, "gpt-5.1")
	_, found, err := cache.Get(cacheKeySuffix)
	require.NoError(t, err)
	assert.False(t, found)

	nextRecorder := httptest.NewRecorder()
	nextCtx, _ := gin.CreateTestContext(nextRecorder)
	nextCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	common.SetContextKey(nextCtx, constant.ContextKeyIsStream, true)
	assert.True(t, IsTransientRouteCooling(nextCtx, 5, "gpt-5.1"))
	assert.False(t, IsTransientRouteCooling(nextCtx, 5, "gpt-5.2"))

	RecordChannelAffinity(ctx, 5)
	_, found, err = cache.Get(cacheKeySuffix)
	require.NoError(t, err)
	assert.False(t, found)
}
