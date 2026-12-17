package grpc

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestBlocksSubscriptionEndToEnd(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "blk.sock")
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{Listen: sock})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := geyserpb.NewGeyserClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var targetPK, otherPK, ownerPK solana.PublicKey
	targetPK[0], otherPK[0], ownerPK[0] = 0x11, 0x22, 0x33
	var sig1, sig2 solana.Signature
	sig1[0], sig2[0] = 0xa1, 0xa2

	incTrue := true
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Blocks: map[string]*geyserpb.SubscribeRequestFilterBlocks{
			"filtered": {
				AccountInclude:      []string{targetPK.String()},
				IncludeTransactions: &incTrue,
				IncludeAccounts:     &incTrue,
				IncludeEntries:      &incTrue,
			},
		},
	}))
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	tx1 := &solana.Transaction{
		Signatures: []solana.Signature{sig1},
		Message:    solana.Message{AccountKeys: []solana.PublicKey{targetPK, ownerPK}},
	}
	tx2 := &solana.Transaction{
		Signatures: []solana.Signature{sig2},
		Message:    solana.Message{AccountKeys: []solana.PublicKey{otherPK, ownerPK}},
	}
	bankID := feed.BankID{Slot: 555, Gen: 1}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   bankID,
		Parent: 554,
		Union:  hub.UnionFilter(),
		Meta: &feed.BlockMeta{
			Bank:            bankID,
			Parent:          554,
			Blockhash:       solana.Hash{0xaa},
			ParentBlockhash: solana.Hash{0xbb},
			BlockHeight:     123,
			BlockTime:       1776000000,
			TxCount:         2,
			EntriesCount:    1,
		},
		Txs: []feed.TxEvent{
			{Bank: bankID, Index: 0, Signature: sig1, Tx: tx1, Fee: 5000},
			{Bank: bankID, Index: 1, Signature: sig2, Tx: tx2, Fee: 5000},
		},
		Accounts: []feed.AccountEvent{
			{Bank: bankID, Pubkey: targetPK, Owner: ownerPK, Lamports: 100, WriteVersion: 1, TxIndex: 0, Signature: sig1},
			{Bank: bankID, Pubkey: otherPK, Owner: ownerPK, Lamports: 200, WriteVersion: 2, TxIndex: 1, Signature: sig2},
		},
		Entries: []feed.EntryEvent{
			{Bank: bankID, Index: 0, NumHashes: 50, Hash: solana.Hash{0xcc}, ExecutedTransactionCount: 2},
		},
	})

	upd, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []string{"filtered"}, upd.Filters)
	blk := upd.GetBlock()
	require.NotNil(t, blk)
	assert.Equal(t, uint64(555), blk.Slot)
	assert.Equal(t, uint64(554), blk.ParentSlot)
	assert.Equal(t, uint64(2), blk.ExecutedTransactionCount)
	assert.Equal(t, uint64(2), blk.UpdatedAccountCount)
	assert.Equal(t, uint64(1), blk.EntriesCount)
	require.Len(t, blk.Transactions, 1)
	assert.Equal(t, sig1[:], blk.Transactions[0].Signature)
	require.Len(t, blk.Accounts, 1)
	assert.Equal(t, targetPK[:], blk.Accounts[0].Pubkey)
	require.Len(t, blk.Entries, 1)
}

func TestServerPingHeartbeatAndGrpcHealth(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "hb.sock")
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{
		Listen:       sock,
		PingInterval: 60 * time.Millisecond,
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Standard gRPC health probe returns SERVING.
	hc := healthpb.NewHealthClient(conn)
	hresp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: "geyser.Geyser"})
	require.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, hresp.Status)

	// 2. Idle Subscribe stream receives server-initiated SubscribeUpdatePing.
	client := geyserpb.NewGeyserClient(conn)
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
	}))
	upd, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetPing(), "expected server-initiated SubscribeUpdatePing")
	require.NotNil(t, upd.CreatedAt)
}

func TestFilterApplyCoalescing(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "coal.sock")
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{
		Listen:              sock,
		PingInterval:        -1,
		FilterApplyInterval: 80 * time.Millisecond,
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := geyserpb.NewGeyserClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	var pk0 solana.PublicKey
	pk0[0] = 1
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"a": {Account: []string{pk0.String()}},
		},
	}))
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	// Send 5 rapid filter updates within 80ms; 1st applies immediately, remaining coalesce into 1 apply.
	for i := 1; i <= 5; i++ {
		var pk solana.PublicKey
		pk[0] = byte(i + 10)
		require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
			Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
				"a": {Account: []string{pk.String()}},
			},
			Ping: &geyserpb.SubscribeRequestPing{Id: int32(i)},
		}))
	}

	var gotFinalPong bool
	for !gotFinalPong {
		upd, rerr := stream.Recv()
		require.NoError(t, rerr)
		if p := upd.GetPong(); p != nil && p.Id == 5 {
			gotFinalPong = true
		}
	}
	snap := hub.Metrics().Snapshot()
	assert.LessOrEqual(t, snap.FilterUpdates, uint64(3), "rapid filter updates must coalesce")
	assert.GreaterOrEqual(t, snap.FilterUpdatesCoalesced, uint64(1), "coalesced counter must increment")
}

func TestLockFreeWireCacheConcurrentFanout(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "fan.sock")
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{Listen: sock, PingInterval: -1})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := geyserpb.NewGeyserClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const numSubs = 8
	streams := make([]grpc.BidiStreamingClient[geyserpb.SubscribeRequest, geyserpb.SubscribeUpdate], numSubs)
	for i := 0; i < numSubs; i++ {
		st, serr := client.Subscribe(ctx)
		require.NoError(t, serr)
		require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
			Accounts:     map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {}},
			Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"t": {}},
		}))
		streams[i] = st
	}
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == numSubs }, 2*time.Second, 10*time.Millisecond)

	bankID := feed.BankID{Slot: 777, Gen: 1}
	accts := make([]feed.AccountEvent, 16)
	txs := make([]feed.TxEvent, 16)
	for i := 0; i < 16; i++ {
		var pk solana.PublicKey
		pk[0] = byte(i + 1)
		var sig solana.Signature
		sig[0] = byte(i + 1)
		accts[i] = feed.AccountEvent{
			Bank: bankID, Pubkey: pk, Lamports: uint64(i + 1), Data: []byte("hello"),
			WriteVersion: uint64(1000 + i), TxIndex: int32(i), Signature: sig,
		}
		txs[i] = feed.TxEvent{
			Bank: bankID, Index: uint32(i), Signature: sig, Fee: 5000,
			PreBalances: []uint64{10000}, PostBalances: []uint64{5000},
		}
	}
	hub.PublishBank(&feed.CapturedBank{
		Bank:     bankID,
		Parent:   776,
		Union:    hub.UnionFilter(),
		Accounts: accts,
		Txs:      txs,
	})

	var wg sync.WaitGroup
	for i := 0; i < numSubs; i++ {
		wg.Add(1)
		go func(st grpc.BidiStreamingClient[geyserpb.SubscribeRequest, geyserpb.SubscribeUpdate]) {
			defer wg.Done()
			gotAccts, gotTxs := 0, 0
			for gotAccts < 16 || gotTxs < 16 {
				upd, rerr := st.Recv()
				require.NoError(t, rerr)
				if upd.GetAccount() != nil {
					gotAccts++
				} else if upd.GetTransaction() != nil {
					gotTxs++
				}
			}
		}(streams[i])
	}
	wg.Wait()
	snap := hub.Metrics().Snapshot()
	assert.Greater(t, snap.WireCacheHits, uint64(0), "multi-sub fanout must hit lock-free wire cache")
}

func TestTokenFileHotReloadAndClientIDResumeGrace(t *testing.T) {
	dir := shortSocketDir(t)
	tokPath := filepath.Join(dir, "tokens.txt")
	require.NoError(t, os.WriteFile(tokPath, []byte("tok-v1\n"), 0o600))

	sock := "unix://" + filepath.Join(dir, "reload.sock")
	cfg := feed.DefaultConfig()
	cfg.ResumeGrace = 30 * time.Second
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{
		Listen:              sock,
		TokenFile:           tokPath,
		PingInterval:        -1,
		TokenReloadInterval: -1,
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := geyserpb.NewGeyserClient(conn)

	// 1. tok-v1 succeeds, tok-v2 fails before hot reload.
	ctxV1 := metadata.AppendToOutgoingContext(context.Background(), "x-token", "tok-v1")
	ctxV2 := metadata.AppendToOutgoingContext(context.Background(), "x-token", "tok-v2")
	_, err = client.Ping(ctxV1, &geyserpb.PingRequest{Count: 1})
	require.NoError(t, err)
	_, err = client.Ping(ctxV2, &geyserpb.PingRequest{Count: 1})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. Rotate token file on disk and call ReloadTokens without restart.
	require.NoError(t, os.WriteFile(tokPath, []byte("tok-v2\n"), 0o600))
	require.NoError(t, srv.ReloadTokens())

	_, err = client.Ping(ctxV2, &geyserpb.PingRequest{Count: 2})
	require.NoError(t, err)
	_, err = client.Ping(ctxV1, &geyserpb.PingRequest{Count: 3})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 3. x-client-id preserves ResumeGrace across brief disconnect so from_slot succeeds.
	var watched solana.PublicKey
	watched[0] = 0x5A
	ctx1, cancel1 := context.WithCancel(metadata.AppendToOutgoingContext(context.Background(), "x-token", "tok-v2", "x-client-id", "bot-alpha"))
	st1, err := client.Subscribe(ctx1)
	require.NoError(t, err)
	require.NoError(t, st1.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{watched.String()}}},
	}))
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	// Disconnect client briefly while bank 100 is published; ResumeGrace keeps watched key in UnionFilter!
	cancel1()
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 0 }, 2*time.Second, 10*time.Millisecond)
	u := hub.UnionFilter()
	require.NotNil(t, u, "ResumeGrace must retain UnionFilter during brief disconnect")
	require.True(t, u.MatchAccount(watched, solana.PublicKey{}))

	bankID := feed.BankID{Slot: 100, Gen: 1}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   bankID,
		Parent: 99,
		Union:  u,
		Accounts: []feed.AccountEvent{{
			Bank: bankID, Pubkey: watched, Lamports: 4242, WriteVersion: 1,
		}},
	})

	// Reconnect with same x-client-id and from_slot=100 -> must replay missed slot 100!
	fromSlot := uint64(100)
	ctx2, cancel2 := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "x-token", "tok-v2", "x-client-id", "bot-alpha"), 5*time.Second)
	defer cancel2()
	st2, err := client.Subscribe(ctx2)
	require.NoError(t, err)
	require.NoError(t, st2.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{watched.String()}}},
		FromSlot: &fromSlot,
	}))
	upd, err := st2.Recv()
	require.NoError(t, err)
	require.NotNil(t, upd.GetAccount())
	assert.Equal(t, uint64(4242), upd.GetAccount().Account.Lamports)
}
