package grpc

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestStress64SubscribersChaosAndBlockWireCache exercises 64 concurrent gRPC
// subscribers across raw/zstd/gzip encodings, disjoint owner filters, full
// blocks fanout (hitting bankWireEntry.blockWires), intra-slot streaming
// deltas (hitting hubRouter), slow-consumer eviction, and mid-stream churn
// under -race.
func TestStress64SubscribersChaosAndBlockWireCache(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllAccounts = true
	cfg.AllowAllTransactions = true
	cfg.StreamIntraSlot = true
	cfg.MaxSubscribers = 96
	cfg.ResumeSlots = 32
	cfg.ResumeMB = 128
	cfg.SubscriberQueueMB = 2
	cfg.MaxBankCaptureMB = 16

	hub := feed.NewHub(cfg)
	defer hub.Close()

	srv, err := NewServer(hub, nil, Config{
		Listen: "127.0.0.1:0",
	})
	require.NoError(t, err)
	srv.Start()
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := geyserpb.NewGeyserClient(conn)

	const (
		numBlocksSubs   = 8
		numDisjointSubs = 40
		numFirehoseSubs = 8
		numSlowSubs     = 8 // never drain -> triggers slow-consumer eviction mid-flight
		totalSubs       = numBlocksSubs + numDisjointSubs + numFirehoseSubs + numSlowSubs
		numBanks        = 12
	)

	owners := make([]solana.PublicKey, numDisjointSubs)
	for i := range owners {
		owners[i][0] = byte(i + 1)
		owners[i][31] = 0xAA
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		wg             sync.WaitGroup
		readyWg        sync.WaitGroup
		blocksReceived atomic.Int64
		acctsReceived  atomic.Int64
		txsReceived    atomic.Int64
	)

	openSub := func(idx int, req *geyserpb.SubscribeRequest, comp string, slow bool) {
		var callOpts []grpc.CallOption
		if comp != "" {
			callOpts = append(callOpts, grpc.UseCompressor(comp))
		}
		stream, serr := client.Subscribe(ctx, callOpts...)
		require.NoError(t, serr)
		require.NoError(t, stream.Send(req))
		readyWg.Done()

		if slow {
			// Intentionally stall until context cancels so hub drops this sub mid-burst.
			<-ctx.Done()
			return
		}
		for {
			msg, rerr := stream.Recv()
			if rerr != nil {
				return
			}
			switch msg.UpdateOneof.(type) {
			case *geyserpb.SubscribeUpdate_Block:
				blocksReceived.Add(1)
			case *geyserpb.SubscribeUpdate_Account:
				acctsReceived.Add(1)
			case *geyserpb.SubscribeUpdate_Transaction:
				txsReceived.Add(1)
			}
		}
	}

	readyWg.Add(totalSubs)
	tTrue := true
	processed := geyserpb.CommitmentLevel_PROCESSED

	for i := 0; i < numBlocksSubs; i++ {
		comp := ""
		if i%3 == 1 {
			comp = ZstdName
		} else if i%3 == 2 {
			comp = GzipName
		}
		req := &geyserpb.SubscribeRequest{
			Commitment: &processed,
			Blocks: map[string]*geyserpb.SubscribeRequestFilterBlocks{
				"blk": {
					IncludeTransactions: &tTrue,
					IncludeAccounts:     &tTrue,
					IncludeEntries:      &tTrue,
				},
			},
		}
		wg.Add(1)
		go func(idx int, r *geyserpb.SubscribeRequest, c string) {
			defer wg.Done()
			openSub(idx, r, c, false)
		}(i, req, comp)
	}

	for i := 0; i < numDisjointSubs; i++ {
		comp := ""
		if i%2 == 1 {
			comp = ZstdName
		}
		req := &geyserpb.SubscribeRequest{
			Commitment: &processed,
			Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
				"own": {Owner: []string{owners[i].String()}},
			},
		}
		wg.Add(1)
		go func(idx int, r *geyserpb.SubscribeRequest, c string) {
			defer wg.Done()
			openSub(idx, r, c, false)
		}(numBlocksSubs+i, req, comp)
	}

	for i := 0; i < numFirehoseSubs; i++ {
		comp := ZstdName
		if i%2 == 0 {
			comp = ""
		}
		req := &geyserpb.SubscribeRequest{
			Commitment:   &processed,
			Accounts:     map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {}},
			Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"t": {}},
		}
		wg.Add(1)
		go func(idx int, r *geyserpb.SubscribeRequest, c string) {
			defer wg.Done()
			openSub(idx, r, c, false)
		}(numBlocksSubs+numDisjointSubs+i, req, comp)
	}

	for i := 0; i < numSlowSubs; i++ {
		req := &geyserpb.SubscribeRequest{
			Commitment: &processed,
			Accounts:   map[string]*geyserpb.SubscribeRequestFilterAccounts{"slow": {}},
		}
		wg.Add(1)
		go func(idx int, r *geyserpb.SubscribeRequest) {
			defer wg.Done()
			openSub(idx, r, "", true)
		}(numBlocksSubs+numDisjointSubs+numFirehoseSubs+i, req)
	}

	readyWg.Wait()
	require.Eventually(t, func() bool {
		return hub.Metrics().ActiveSubscribers.Load() == int64(totalSubs)
	}, 5*time.Second, 10*time.Millisecond)

	// Publish banks with intra-slot streaming deltas + full bank seal + finalization.
	payload := bytes.Repeat([]byte{0x5A}, 256)
	var writeVer uint64 = 1
	for s := uint64(100); s < 100+numBanks; s++ {
		bank := feed.BankID{Slot: s, Gen: s}
		u := hub.UnionFilter()
		hub.PublishStreamOpenWithUnion(bank, s-1, u)

		deltaAccts := make([]feed.AccountEvent, 10)
		for j := range deltaAccts {
			var pk solana.PublicKey
			pk[0] = byte(s)
			pk[1] = byte(j)
			deltaAccts[j] = feed.AccountEvent{
				Bank:         bank,
				Pubkey:       pk,
				Owner:        owners[j%len(owners)],
				Lamports:     1000 + uint64(j),
				WriteVersion: writeVer,
				Data:         payload,
			}
			writeVer++
		}
		hub.PublishStreamDelta(&feed.CapturedDelta{
			Bank:     bank,
			Parent:   s - 1,
			Accounts: deltaAccts,
			Union:    u,
		})

		tailAccts := make([]feed.AccountEvent, numDisjointSubs)
		for j := range tailAccts {
			var pk solana.PublicKey
			pk[0] = byte(s)
			pk[2] = byte(j + 1)
			tailAccts[j] = feed.AccountEvent{
				Bank:         bank,
				Pubkey:       pk,
				Owner:        owners[j],
				Lamports:     2000 + uint64(j),
				WriteVersion: writeVer,
				Data:         payload,
			}
			writeVer++
		}
		cb := &feed.CapturedBank{
			Bank:   bank,
			Parent: s - 1,
			Union:  u,
			Meta: &feed.BlockMeta{
				Bank:                bank,
				Parent:              s - 1,
				Blockhash:           solana.Hash{byte(s)},
				ParentBlockhash:     solana.Hash{byte(s - 1)},
				BlockHeight:         s,
				TxCount:             1,
				UpdatedAccountCount: uint64(len(tailAccts)),
				EntriesCount:        1,
			},
			Entries: []feed.EntryEvent{{
				Bank:                     bank,
				Index:                    0,
				NumHashes:                16,
				Hash:                     solana.Hash{byte(s), 1},
				ExecutedTransactionCount: 1,
			}},
			Txs: []feed.TxEvent{{
				Bank:      bank,
				Index:     0,
				Signature: solana.Signature{byte(s), 2},
				Fee:       5000,
			}},
			Accounts: tailAccts,
		}
		hub.PublishBank(cb)
		hub.MarkFinalized(s, solana.Hash{byte(s)})
	}

	require.Eventually(t, func() bool {
		return blocksReceived.Load() >= int64(numBlocksSubs*numBanks) &&
			txsReceived.Load() >= int64(numFirehoseSubs*numBanks) &&
			acctsReceived.Load() >= int64(numDisjointSubs*numBanks)
	}, 10*time.Second, 20*time.Millisecond)

	// Shared blockWires + wire cache must show substantial multi-subscriber hits.
	require.Greater(t, hub.Metrics().WireCacheHits.Load(), uint64(numBlocksSubs*(numBanks-1)))

	cancel()
	wg.Wait()
}
