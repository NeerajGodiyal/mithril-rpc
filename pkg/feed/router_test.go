package feed

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestInvertedRouterDisjoint32Subs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxSubscribers = 64
	hub := NewHub(cfg)
	defer hub.Close()

	const numSubs = 32
	ctx := context.Background()
	subs := make([]*Subscription, numSubs)
	watchedAcct := make([]solana.PublicKey, numSubs)
	watchedTx := make([]solana.PublicKey, numSubs)

	for i := 0; i < numSubs; i++ {
		watchedAcct[i][0] = byte(i + 1)
		watchedAcct[i][1] = 0xAA
		watchedTx[i][0] = byte(i + 1)
		watchedTx[i][1] = 0xBB
		s, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
			"a": {Accounts: []solana.PublicKey{watchedAcct[i]}},
			"t": {TxInclude: []solana.PublicKey{watchedTx[i]}},
		})
		require.NoError(t, err)
		defer s.Close()
		subs[i] = s
	}

	require.Equal(t, int64(numSubs*2), hub.Metrics().Snapshot().UnionKeys)

	bankID := BankID{Slot: 900, Gen: 1}
	accts := make([]AccountEvent, 0, numSubs*2)
	txs := make([]TxEvent, 0, numSubs*2)
	for i := 0; i < numSubs; i++ {
		accts = append(accts, AccountEvent{
			Bank: bankID, Pubkey: watchedAcct[i], Lamports: uint64(i + 100), WriteVersion: uint64(i + 1),
		})
		var noise solana.PublicKey
		noise[0] = byte(i + 100)
		noise[2] = 0xFF
		accts = append(accts, AccountEvent{
			Bank: bankID, Pubkey: noise, Lamports: 1, WriteVersion: uint64(1000 + i),
		})

		var sig solana.Signature
		sig[0] = byte(i + 1)
		txs = append(txs, TxEvent{
			Bank:      bankID,
			Index:     uint32(i * 2),
			Signature: sig,
			Tx:        &solana.Transaction{Message: solana.Message{AccountKeys: []solana.PublicKey{watchedTx[i]}}},
		})
		var noiseSig solana.Signature
		noiseSig[0] = byte(i + 100)
		txs = append(txs, TxEvent{
			Bank:      bankID,
			Index:     uint32(i*2 + 1),
			Signature: noiseSig,
			Tx:        &solana.Transaction{Message: solana.Message{AccountKeys: []solana.PublicKey{noise}}},
		})
	}

	hub.PublishBank(&CapturedBank{
		Bank:     bankID,
		Parent:   899,
		Union:    hub.UnionFilter(),
		Accounts: accts,
		Txs:      txs,
	})

	for i := 0; i < numSubs; i++ {
		select {
		case b := <-subs[i].C():
			require.Len(t, b.Accounts, 1)
			require.Equal(t, watchedAcct[i], b.Accounts[0].Pubkey)
			require.Len(t, b.Txs, 1)
			require.Equal(t, uint32(i*2), b.Txs[0].Index)
		case <-time.After(3 * time.Second):
			t.Fatalf("sub %d timed out waiting for routed batch", i)
		}
	}
}

func BenchmarkHubDisjoint32Subs(b *testing.B) {
	cfg := DefaultConfig()
	cfg.MaxSubscribers = 64
	hub := NewHub(cfg)
	defer hub.Close()

	const numSubs = 32
	ctx := context.Background()
	subs := make([]*Subscription, numSubs)
	accts := make([]AccountEvent, 0, 512)
	txs := make([]TxEvent, 0, 256)
	for i := 0; i < numSubs; i++ {
		var ak, tk solana.PublicKey
		ak[0], ak[1] = byte(i+1), 0xA1
		tk[0], tk[1] = byte(i+1), 0xB1
		s, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
			"a": {Accounts: []solana.PublicKey{ak}},
			"t": {TxInclude: []solana.PublicKey{tk}},
		})
		if err != nil {
			b.Fatal(err)
		}
		defer s.Close()
		subs[i] = s
		for k := 0; k < 16; k++ {
			accts = append(accts, AccountEvent{Pubkey: ak, Lamports: uint64(k + 1), WriteVersion: uint64(i*16 + k + 1)})
		}
		for k := 0; k < 8; k++ {
			var sig solana.Signature
			sig[0], sig[1] = byte(i+1), byte(k+1)
			txs = append(txs, TxEvent{
				Index:     uint32(i*8 + k),
				Signature: sig,
				Tx:        &solana.Transaction{Message: solana.Message{AccountKeys: []solana.PublicKey{tk}}},
			})
		}
	}
	u := hub.UnionFilter()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		slot := uint64(1000 + i)
		hub.PublishBank(&CapturedBank{
			Bank:     BankID{Slot: slot, Gen: 1},
			Parent:   slot - 1,
			Union:    u,
			Accounts: accts,
			Txs:      txs,
		})
		for j := 0; j < numSubs; j++ {
			<-subs[j].C()
		}
	}
}

func TestInvertedRouterSharedOwnerMemcmpAndDataSize(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxSubscribers = 64
	hub := NewHub(cfg)
	defer hub.Close()

	var hotOwner solana.PublicKey
	hotOwner[0] = 0xDE
	hotOwner[31] = 0xAD

	ctx := context.Background()

	// 8 Anchor discriminator subs (8B at offset 0), one with 12B memcmp to verify full rematch.
	discSubs := make([]*Subscription, 8)
	for i := 0; i < 8; i++ {
		disc := make([]byte, 8)
		binary.LittleEndian.PutUint64(disc, uint64(0x1000+i))
		if i == 7 {
			disc = append(disc, 0xAA, 0xBB, 0xCC, 0xDD)
		}
		s, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
			"p": {
				Owners: []solana.PublicKey{hotOwner},
				Memcmp: []Memcmp{{Offset: 0, Bytes: disc}},
			},
		})
		require.NoError(t, err)
		defer s.Close()
		discSubs[i] = s
	}

	// 4 subs with 4-byte memcmp at offset 8.
	m4Subs := make([]*Subscription, 4)
	for i := 0; i < 4; i++ {
		p4 := make([]byte, 4)
		binary.LittleEndian.PutUint32(p4, uint32(0x4000+i))
		s, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
			"p": {
				Owners: []solana.PublicKey{hotOwner},
				Memcmp: []Memcmp{{Offset: 8, Bytes: p4}},
			},
		})
		require.NoError(t, err)
		defer s.Close()
		m4Subs[i] = s
	}

	// 2 DataSize-only subs (82 and 165).
	ds82, ds165 := uint64(82), uint64(165)
	subDS82, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
		"p": {Owners: []solana.PublicKey{hotOwner}, DataSize: &ds82},
	})
	require.NoError(t, err)
	defer subDS82.Close()

	subDS165, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
		"p": {Owners: []solana.PublicKey{hotOwner}, DataSize: &ds165},
	})
	require.NoError(t, err)
	defer subDS165.Close()

	// 1 unconditional owner watcher.
	subAllOwner, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
		"p": {Owners: []solana.PublicKey{hotOwner}},
	})
	require.NoError(t, err)
	defer subAllOwner.Close()

	bankID := BankID{Slot: 2000, Gen: 1}
	var accts []AccountEvent
	wv := uint64(1)
	makeKey := func(tag byte) solana.PublicKey {
		var k solana.PublicKey
		k[0] = tag
		return k
	}

	// 0..6 match discSubs[0..6]
	for i := 0; i < 7; i++ {
		data := make([]byte, 32)
		binary.LittleEndian.PutUint64(data[0:8], uint64(0x1000+i))
		accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(byte(i + 1)), Owner: hotOwner, Data: data, WriteVersion: wv})
		wv++
	}
	// Prefix-only match for discSubs[7] (first 8 bytes match, trailing 4 bytes differ -> MUST NOT deliver)
	badDisc7 := make([]byte, 32)
	binary.LittleEndian.PutUint64(badDisc7[0:8], uint64(0x1007))
	badDisc7[8] = 0x99
	accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(20), Owner: hotOwner, Data: badDisc7, WriteVersion: wv})
	wv++

	// Exact 12-byte match for discSubs[7]
	goodDisc7 := make([]byte, 32)
	binary.LittleEndian.PutUint64(goodDisc7[0:8], uint64(0x1007))
	copy(goodDisc7[8:12], []byte{0xAA, 0xBB, 0xCC, 0xDD})
	accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(21), Owner: hotOwner, Data: goodDisc7, WriteVersion: wv})
	wv++

	// Matches m4Subs[2] AND DataSize 82 simultaneously!
	bothM4DS82 := make([]byte, 82)
	binary.LittleEndian.PutUint32(bothM4DS82[8:12], 0x4002)
	accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(30), Owner: hotOwner, Data: bothM4DS82, WriteVersion: wv})
	wv++

	// Matches DataSize 165
	accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(31), Owner: hotOwner, Data: make([]byte, 165), WriteVersion: wv})
	wv++

	// Short 3-byte account (cannot match 4B/8B memcmp or 82/165, only unconditional owner)
	accts = append(accts, AccountEvent{Bank: bankID, Pubkey: makeKey(32), Owner: hotOwner, Data: []byte{1, 2, 3}, WriteVersion: wv})

	hub.PublishBank(&CapturedBank{
		Bank:     bankID,
		Parent:   1999,
		Union:    hub.UnionFilter(),
		Accounts: accts,
	})

	for i := 0; i < 7; i++ {
		b := <-discSubs[i].C()
		require.Len(t, b.Accounts, 1)
		require.Equal(t, makeKey(byte(i+1)), b.Accounts[0].Pubkey)
	}
	b7 := <-discSubs[7].C()
	require.Len(t, b7.Accounts, 1)
	require.Equal(t, makeKey(21), b7.Accounts[0].Pubkey)

	for i := 0; i < 4; i++ {
		b := <-m4Subs[i].C()
		if i == 2 {
			require.Len(t, b.Accounts, 1)
			require.Equal(t, makeKey(30), b.Accounts[0].Pubkey)
		} else {
			require.Empty(t, b.Accounts)
		}
	}
	b82 := <-subDS82.C()
	require.Len(t, b82.Accounts, 1)
	require.Equal(t, makeKey(30), b82.Accounts[0].Pubkey)

	b165 := <-subDS165.C()
	require.Len(t, b165.Accounts, 1)
	require.Equal(t, makeKey(31), b165.Accounts[0].Pubkey)

	bAll := <-subAllOwner.C()
	require.Len(t, bAll.Accounts, len(accts))
}

func TestSimpleMasksAndDirectFlags(t *testing.T) {
	// AllTransactions + AllVoteTransactions must activate simpleAllTxMask.
	csAll := compileSubscription(map[string]Filter{
		"all": {AllTransactions: true, AllVoteTransactions: true},
	})
	require.NotZero(t, csAll.simpleAllTxMask)
	require.Zero(t, csAll.simpleAllNonVoteTxMask)

	// Pure single-part selective key/owner activates simpleDirectAcctMask.
	var k1, k2 solana.PublicKey
	k1[0], k2[0] = 1, 2
	csDir := compileSubscription(map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}},
		"t": {TxInclude: []solana.PublicKey{k2}},
	})
	require.NotZero(t, csDir.simpleDirectAcctMask)
	require.NotZero(t, csDir.simpleDirectTxMask)

	// Adding memcmp or combined sig+include must NOT set direct masks.
	var sig solana.Signature
	sig[0] = 9
	csComplex := compileSubscription(map[string]Filter{
		"a": {Accounts: []solana.PublicKey{k1}, Memcmp: []Memcmp{{Offset: 0, Bytes: []byte{1, 2, 3, 4}}}},
		"t": {TxInclude: []solana.PublicKey{k2}, TxSignature: &sig},
	})
	require.Zero(t, csComplex.simpleDirectAcctMask)
	require.Zero(t, csComplex.simpleDirectTxMask)
}

func BenchmarkHubSharedOwnerMemcmp64Subs(b *testing.B) {
	cfg := DefaultConfig()
	cfg.MaxSubscribers = 128
	hub := NewHub(cfg)
	defer hub.Close()

	var hotOwner solana.PublicKey
	hotOwner[0] = 0xAA
	const numSubs = 64
	ctx := context.Background()
	subs := make([]*Subscription, numSubs)
	accts := make([]AccountEvent, 0, 512)
	for i := 0; i < numSubs; i++ {
		disc := make([]byte, 8)
		binary.LittleEndian.PutUint64(disc, uint64(0xBEEF0000+i))
		s, err := hub.Subscribe(ctx, "", Options{Level: bankview.Processed}, map[string]Filter{
			"p": {Owners: []solana.PublicKey{hotOwner}, Memcmp: []Memcmp{{Offset: 0, Bytes: disc}}},
		})
		if err != nil {
			b.Fatal(err)
		}
		defer s.Close()
		subs[i] = s
		for k := 0; k < 8; k++ {
			data := make([]byte, 64)
			binary.LittleEndian.PutUint64(data[0:8], uint64(0xBEEF0000+i))
			var pk solana.PublicKey
			binary.LittleEndian.PutUint64(pk[:8], uint64(i*8+k+1))
			accts = append(accts, AccountEvent{Pubkey: pk, Owner: hotOwner, Data: data, WriteVersion: uint64(i*8 + k + 1)})
		}
	}
	u := hub.UnionFilter()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		slot := uint64(5000 + i)
		hub.PublishBank(&CapturedBank{
			Bank:     BankID{Slot: slot, Gen: 1},
			Parent:   slot - 1,
			Union:    u,
			Accounts: accts,
		})
		for j := 0; j < numSubs; j++ {
			<-subs[j].C()
		}
	}
}

func BenchmarkPubkeySet100kCompile(b *testing.B) {
	keys := make([]solana.PublicKey, 100_000)
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:8], uint64(i+1))
		binary.LittleEndian.PutUint64(keys[i][8:16], uint64(i+1)*0x9e3779b97f4a7c15)
	}
	parts := map[string]Filter{"a": {Accounts: keys}}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		u, err := CompilePartsUnion(parts, 200_000)
		if err != nil || u.TotalKeys() != 100_000 {
			b.Fatal(err)
		}
	}
}
