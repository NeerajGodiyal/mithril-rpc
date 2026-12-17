//go:build modules

package node

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNodeFeedPoolLoggerModuleWithEmptyGrpcListen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, err := startNodeFeed(ctx, nil, config.FeedConfig{
		Enabled:    true,
		GrpcListen: "",
		Modules:    []string{"pool_logger"},
	})
	require.NoError(t, err)
	require.NotNil(t, rt)
	defer rt.Close()

	assert.Nil(t, rt.srv)
	assert.NotNil(t, rt.hub)
	require.Eventually(t, func() bool {
		u := rt.hub.UnionFilter()
		return u != nil && u.HasAccountInterest()
	}, time.Second, 5*time.Millisecond)

	_, ok := feed.RegisteredModule("pool_logger")
	assert.True(t, ok)
}
