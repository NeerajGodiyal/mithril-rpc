package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestNodeFeedDisabledVsStandaloneStartStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Disabled keeps everything nil and allocates nothing.
	rt, err := startNodeFeed(ctx, nil, config.FeedConfig{Enabled: false})
	require.NoError(t, err)
	assert.Nil(t, rt)
	assert.Nil(t, replay.FeedHub())
	assert.Nil(t, replay.FeedBankViews())

	// Enabled without rpcServer uses standalone FeedBankViews and private Unix socket.
	sockDir, err := os.MkdirTemp("/tmp", "mnf-*")
	require.NoError(t, err)
	defer os.RemoveAll(sockDir)
	listen := "unix://" + filepath.Join(sockDir, "feed.sock")

	rt, err = startNodeFeed(ctx, nil, config.FeedConfig{
		Enabled:    true,
		GrpcListen: listen,
	})
	require.NoError(t, err)
	require.NotNil(t, rt)
	assert.NotNil(t, replay.FeedHub())
	assert.NotNil(t, replay.FeedBankViews())

	conn, err := grpc.NewClient(listen, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	client := geyserpb.NewGeyserClient(conn)
	pong, err := client.Ping(ctx, &geyserpb.PingRequest{Count: 5})
	require.NoError(t, err)
	assert.Equal(t, int32(5), pong.Count)
	_ = conn.Close()

	rt.Close()
	assert.Nil(t, replay.FeedHub())
	assert.Nil(t, replay.FeedBankViews())

	// Fail-closed non-loopback check via node startup path too.
	_, err = startNodeFeed(ctx, nil, config.FeedConfig{
		Enabled:    true,
		GrpcListen: "0.0.0.0:0",
	})
	require.Error(t, err)
	assert.Nil(t, replay.FeedHub())
	assert.Nil(t, replay.FeedBankViews())

	// Empty GrpcListen disables the gRPC server cleanly while keeping hub & modules active.
	rtNoGrpc, err := startNodeFeed(ctx, nil, config.FeedConfig{
		Enabled:    true,
		GrpcListen: "",
	})
	require.NoError(t, err)
	require.NotNil(t, rtNoGrpc)
	assert.NotNil(t, rtNoGrpc.hub)
	assert.Nil(t, rtNoGrpc.srv)
	assert.NotNil(t, replay.FeedHub())
	rtNoGrpc.Close()
	assert.Nil(t, replay.FeedHub())
}
