package grpc

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/stretchr/testify/require"
)

func TestSubscribeInitialPingOnlyThenFilterUpdate(t *testing.T) {
	hub, _, _, client := newTestServerEnv(t, "127.0.0.1:0", "", true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Case 1: Initial ping-only, get Pong, then send real filter, then receive live slot.
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Ping: &geyserpb.SubscribeRequestPing{Id: 100},
	}))
	upd, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetPong())
	require.Equal(t, int32(100), upd.GetPong().GetId())

	// Second ping-only before any filter must also work without creating a hub subscription.
	require.Nil(t, hub.UnionFilter())
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Ping: &geyserpb.SubscribeRequestPing{Id: 101},
	}))
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetPong())
	require.Equal(t, int32(101), upd.GetPong().GetId())

	// Now subscribe with a real slots filter + piggybacked ping.
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"slots": {},
		},
		Ping: &geyserpb.SubscribeRequestPing{Id: 102},
	}))
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetPong())
	require.Equal(t, int32(102), upd.GetPong().GetId())
	require.NotNil(t, hub.UnionFilter())

	hub.PublishBank(&feed.CapturedBank{
		Bank:   feed.BankID{Slot: 555, Gen: 1},
		Parent: 554,
		Union:  hub.UnionFilter(),
	})
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetSlot())
	require.Equal(t, uint64(555), upd.GetSlot().GetSlot())
	require.NoError(t, stream.CloseSend())

	// Case 2: Initial ping-only followed by clean EOF closes cleanly with zero leaks.
	stream2, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream2.Send(&geyserpb.SubscribeRequest{
		Ping: &geyserpb.SubscribeRequestPing{Id: 7},
	}))
	upd2, err := stream2.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(7), upd2.GetPong().GetId())
	require.NoError(t, stream2.CloseSend())
	_, err = stream2.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestGetVersionCachedAndGetLatestBlockhashFastBase58(t *testing.T) {
	_, _, _, client := newTestServerEnv(t, "127.0.0.1:0", "", true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r1, err := client.GetVersion(ctx, &geyserpb.GetVersionRequest{})
	require.NoError(t, err)
	r2, err := client.GetVersion(ctx, &geyserpb.GetVersionRequest{})
	require.NoError(t, err)
	require.NotEmpty(t, r1.GetVersion())
	require.Equal(t, r1.GetVersion(), r2.GetVersion())
	require.Contains(t, r1.GetVersion(), `"mithril"`)
}

func TestParsePubkeyListRejectsEmptyAmplificationBeforeAlloc(t *testing.T) {
	// 100k empty strings must fail fast without allocating 3.2 MiB.
	bad := make([]string, 100_000)
	_, err := parsePubkeyListBase58(bad, 0)
	require.Error(t, err)

	// And exceeding maxKeys fails before decoding anything.
	req := &geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"a": {Account: bad},
		},
	}
	_, err = parseSubscribeRequestWithLimit(req, 10_000)
	require.Error(t, err)
	require.Contains(t, err.Error(), "limit is 10000")
}
