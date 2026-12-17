package feed

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func makeSeqKeys(prefix byte, n int) []solana.PublicKey {
	keys := make([]solana.PublicKey, n)
	for i := 0; i < n; i++ {
		keys[i][0] = prefix
		binary.LittleEndian.PutUint64(keys[i][1:9], uint64(i+1))
	}
	return keys
}

func TestShardedPubkeySetExactMembership(t *testing.T) {
	// Exceeds pubkeyShardThreshold (16384) to exercise 8-shard parallel build.
	const n = 20000
	keys := makeSeqKeys(0x42, n)
	// Include duplicates to verify exact deduplication across shards.
	withDups := append(append([]solana.PublicKey(nil), keys...), keys[:500]...)
	s := newPubkeySet(withDups)
	require.NotNil(t, s.shards)
	require.Equal(t, n, s.len())

	for i := 0; i < n; i += 7 {
		require.True(t, s.has(keys[i]))
	}
	missing := makeSeqKeys(0x99, 512)
	for _, k := range missing {
		require.False(t, s.has(k))
	}

	seen := 0
	s.forEach(func(k solana.PublicKey) {
		seen++
	})
	require.Equal(t, n, seen)
}

func TestBatchedSubscribe32x10kAndRollbackOnMaxUnionKeys(t *testing.T) {
	// 1. Concurrent 32 x 10k subscribes must all succeed, build sharded UnionFilter
	// and sharded hubRouter, and route matching account writes to the exact subscriber.
	h := NewHub(Config{
		MaxSubscribers:       64,
		MaxKeysPerSubscriber: 20000,
		MaxUnionKeys:         500000,
	})
	defer h.Close()

	const numSubs = 32
	const keysPerSub = 10000
	subs := make([]*Subscription, numSubs)
	subKeys := make([][]solana.PublicKey, numSubs)
	for i := 0; i < numSubs; i++ {
		subKeys[i] = makeSeqKeys(byte(i+1), keysPerSub)
	}

	var wg sync.WaitGroup
	errs := make([]error, numSubs)
	for i := 0; i < numSubs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sub, err := h.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, map[string]Filter{
				"accts": {Accounts: subKeys[idx]},
			})
			subs[idx] = sub
			errs[idx] = err
		}(i)
	}
	wg.Wait()
	for i := 0; i < numSubs; i++ {
		require.NoError(t, errs[i])
		require.NotNil(t, subs[i])
	}

	u := h.UnionFilter()
	require.NotNil(t, u)
	require.Equal(t, numSubs*keysPerSub, u.TotalKeys())
	require.NotNil(t, u.accounts.shards)

	// Publish one bank touching key #0 of each subscriber and verify every sub gets exactly its key.
	accts := make([]AccountEvent, numSubs)
	for i := 0; i < numSubs; i++ {
		accts[i] = AccountEvent{
			Pubkey:       subKeys[i][0],
			Lamports:     uint64(100 + i),
			WriteVersion: uint64(i + 1),
		}
	}
	h.PublishBank(&CapturedBank{
		Bank:     BankID{Slot: 100, Gen: 1},
		Parent:   99,
		Union:    u,
		Accounts: accts,
	})

	for i := 0; i < numSubs; i++ {
		select {
		case b := <-subs[i].C():
			require.Len(t, b.Accounts, 1)
			require.Equal(t, subKeys[i][0], b.Accounts[0].Pubkey)
		case <-time.After(3 * time.Second):
			t.Fatalf("sub %d timed out waiting for routed account", i)
		}
	}

	// Concurrent batch unsubscribe must drop union to nil cleanly.
	for i := 0; i < numSubs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			subs[idx].Close()
		}(i)
	}
	wg.Wait()
	require.Eventually(t, func() bool {
		return h.UnionFilter() == nil
	}, 2*time.Second, 5*time.Millisecond)

	// 2. Rollback check: when a concurrent batch exceeds MaxUnionKeys, earlier
	// valid subscribers succeed and excess subscribers fail with ErrFilterLimit.
	hLim := NewHub(Config{
		MaxSubscribers:       32,
		MaxKeysPerSubscriber: 100,
		MaxUnionKeys:         250,
	})
	defer hLim.Close()

	const limSubs = 8
	limErrs := make([]error, limSubs)
	limOut := make([]*Subscription, limSubs)
	for i := 0; i < limSubs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sub, err := hLim.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, map[string]Filter{
				"accts": {Accounts: makeSeqKeys(byte(100+idx), 100)},
			})
			limOut[idx] = sub
			limErrs[idx] = err
		}(i)
	}
	wg.Wait()
	okCount, limitCount := 0, 0
	for i := 0; i < limSubs; i++ {
		if limErrs[i] == nil {
			okCount++
			limOut[i].Close()
		} else if errors.Is(limErrs[i], ErrFilterLimit) {
			limitCount++
		} else {
			t.Fatalf("unexpected error for sub %d: %v", i, limErrs[i])
		}
	}
	require.Equal(t, 2, okCount)
	require.Equal(t, limSubs-2, limitCount)
}

func TestSubscribeCloseRaceBufferedChannel(t *testing.T) {
	// Stress concurrent Subscribe + UpdateFilters + Close to ensure buffered
	// request channels never deadlock or leak histWg/goroutines.
	for iter := 0; iter < 15; iter++ {
		h := NewHub(Config{MaxSubscribers: 64})
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				sub, err := h.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, map[string]Filter{
					"a": {Accounts: makeSeqKeys(byte(idx+1), 8)},
				})
				if err == nil && sub != nil {
					_ = h.UpdateFilters(sub, map[string]Filter{
						"a": {Accounts: makeSeqKeys(byte(idx+50), 8)},
					})
					sub.Close()
				}
			}(i)
		}
		time.Sleep(time.Millisecond)
		h.Close()
		wg.Wait()
	}
}

func TestImmediateCloseReconnectNoSpuriousLimitOrSlowDisconnect(t *testing.T) {
	// Ensure MaxSubscribers=1 immediate Close + Subscribe + PublishBank
	// never returns ErrTooManySubscribers or inflates SlowDisconnects.
	h := NewHub(Config{
		MaxSubscribers:       1,
		MaxKeysPerSubscriber: 16,
		MaxUnionKeys:         16,
		ResumeGrace:          time.Minute,
	})
	defer h.Close()

	k1 := makeSeqKeys(0x11, 4)
	k2 := makeSeqKeys(0x22, 4)
	for i := 0; i < 30; i++ {
		sub, err := h.Subscribe(context.Background(), "client-a", Options{Level: bankview.Processed}, map[string]Filter{
			"a": {Accounts: k1},
		})
		require.NoError(t, err, "iter %d sub1", i)
		sub.Close()
		h.PublishBank(&CapturedBank{
			Bank:     BankID{Slot: uint64(100 + i), Gen: 1},
			Parent:   uint64(99 + i),
			Union:    h.UnionFilter(),
			Accounts: []AccountEvent{{Pubkey: k1[0], Lamports: 1, WriteVersion: uint64(i + 1)}},
		})
		sub2, err := h.Subscribe(context.Background(), "client-a", Options{Level: bankview.Processed}, map[string]Filter{
			"a": {Accounts: k2},
		})
		require.NoError(t, err, "iter %d sub2", i)
		sub2.Close()
	}
	require.Equal(t, uint64(0), h.Metrics().SlowDisconnects.Load())
}

func BenchmarkHubConcurrentSubscribe32x10k(b *testing.B) {
	const numSubs = 32
	const keysPerSub = 10000
	subParts := make([]map[string]Filter, numSubs)
	for i := 0; i < numSubs; i++ {
		subParts[i] = map[string]Filter{"a": {Accounts: makeSeqKeys(byte(i+1), keysPerSub)}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		h := NewHub(Config{
			MaxSubscribers:       64,
			MaxKeysPerSubscriber: 20000,
			MaxUnionKeys:         500000,
		})
		subs := make([]*Subscription, numSubs)
		var wg sync.WaitGroup
		for i := 0; i < numSubs; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				sub, err := h.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, subParts[idx])
				if err != nil {
					b.Errorf("subscribe %d: %v", idx, err)
					return
				}
				subs[idx] = sub
			}(i)
		}
		wg.Wait()
		h.Close()
	}
}
