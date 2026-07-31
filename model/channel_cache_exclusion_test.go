package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetRandomSatisfiedChannelWithExclusionsUsesNextEligiblePriority(t *testing.T) {
	originalMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true

	channelSyncLock.Lock()
	originalGroupChannels := group2model2channels
	originalChannels := channelsIDM
	originalAdvancedConfigs := channel2advancedCustomConfig
	highPriority := int64(100)
	lowPriority := int64(10)
	weight := uint(100)
	group2model2channels = map[string]map[string][]int{
		"default": {
			"gpt-5.1": {1, 2},
		},
	}
	channelsIDM = map[int]*Channel{
		1: {Id: 1, Priority: &highPriority, Weight: &weight},
		2: {Id: 2, Priority: &lowPriority, Weight: &weight},
	}
	channel2advancedCustomConfig = map[int]*dto.AdvancedCustomConfig{}
	channelSyncLock.Unlock()

	t.Cleanup(func() {
		channelSyncLock.Lock()
		group2model2channels = originalGroupChannels
		channelsIDM = originalChannels
		channel2advancedCustomConfig = originalAdvancedConfigs
		channelSyncLock.Unlock()
		common.MemoryCacheEnabled = originalMemoryCacheEnabled
	})

	channel, err := GetRandomSatisfiedChannelWithExclusions(
		"default",
		"gpt-5.1",
		0,
		"/v1/responses",
		map[int]struct{}{1: {}},
	)
	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 2, channel.Id)
}
