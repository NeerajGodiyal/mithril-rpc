package feed

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/require"
)

func TestColdAccountsRoundTrip(t *testing.T) {
	var sc coldAccountScratch
	accts := []AccountEvent{
		{
			Bank:         BankID{Slot: 100, Gen: 1},
			Pubkey:       solana.PublicKey{1, 2, 3},
			Owner:        solana.PublicKey{4, 5, 6},
			Signature:    solana.Signature{7, 8, 9},
			Lamports:     123456789,
			RentEpoch:    ^uint64(0),
			WriteVersion: 42,
			TxIndex:      3,
			Executable:   true,
			Data:         bytes.Repeat([]byte{0xAB, 0x00, 0xCD}, 1024),
		},
		{
			Bank:         BankID{Slot: 100, Gen: 1},
			Pubkey:       solana.PublicKey{9, 9},
			Owner:        solana.PublicKey{1},
			Lamports:     0,
			RentEpoch:    0,
			WriteVersion: 43,
			TxIndex:      -1,
			Executable:   false,
			Data:         nil,
		},
	}

	blob := sc.encode(accts)
	require.NotEmpty(t, blob)
	require.Equal(t, len(blob), cap(blob), "cold blob must retain zero slack capacity")

	got, err := decodeColdAccounts(blob)
	require.NoError(t, err)
	require.Len(t, got, len(accts))
	for i := range accts {
		require.Equal(t, accts[i], got[i])
	}
}

func TestHubColdCompactionPreservesResumeAndFinalization(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AllowAllAccounts = true
	cfg.ResumeSlots = 64
	cfg.ResumeMB = 256
	h := NewHub(cfg)
	defer h.Close()

	// Seed a live subscriber so union covers all accounts.
	parts := map[string]Filter{"a": {AllAccounts: true}}
	liveSub, err := h.Subscribe(context.Background(), "live", Options{Level: bankview.Processed}, parts)
	require.NoError(t, err)
	defer liveSub.Close()

	// Publish more than coldHotWindow banks with >= coldMinAccountBytes each.
	const totalBanks = coldHotWindow + 20
	payload := bytes.Repeat([]byte("mithril-cold-account-data-"), 3072) // ~80 KiB
	owner := solana.PublicKey{7}
	for i := 0; i < totalBanks; i++ {
		slot := uint64(500 + i)
		var pk solana.PublicKey
		pk[0] = byte(i + 1)
		cb := &CapturedBank{
			Bank:   BankID{Slot: slot, Gen: uint64(i + 1)},
			Parent: slot - 1,
			Union:  h.UnionFilter(),
			Accounts: []AccountEvent{{
				Bank:         BankID{Slot: slot, Gen: uint64(i + 1)},
				Pubkey:       pk,
				Owner:        owner,
				Lamports:     1000 + uint64(i),
				WriteVersion: uint64(i + 1),
				Data:         append([]byte(nil), payload...),
			}},
		}
		h.PublishBank(cb)
	}

	// Drain live subscriber so batches are delivered.
	for i := 0; i < totalBanks; i++ {
		select {
		case b := <-liveSub.C():
			require.Len(t, b.Accounts, 1)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for live bank %d", i)
		}
	}

	// Wait until background compactor shrinks RetainedBytes for aged banks.
	rawTotal := uint64(totalBanks) * uint64(len(payload))
	require.Eventually(t, func() bool {
		return h.Metrics().RetainedBytes.Load() < rawTotal/2
	}, 3*time.Second, 10*time.Millisecond, "expected cold compaction to shrink RetainedBytes")

	// Resume from the oldest (cold-compacted) slot and verify bit-for-bit account data.
	from := uint64(500)
	resSub, err := h.Subscribe(context.Background(), "resume", Options{
		Level:    bankview.Processed,
		FromSlot: &from,
	}, parts)
	require.NoError(t, err)
	defer resSub.Close()

	for i := 0; i < totalBanks; i++ {
		select {
		case b := <-resSub.C():
			require.Equal(t, uint64(500+i), b.Bank.Slot)
			require.Len(t, b.Accounts, 1)
			require.Equal(t, uint64(1000+i), b.Accounts[0].Lamports)
			require.Equal(t, payload, b.Accounts[0].Data)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for resumed bank %d", i)
		}
	}

	// Also verify a finalized-only subscriber receives an aged cold-compacted bank when finalized.
	finSub, err := h.Subscribe(context.Background(), "fin", Options{Level: bankview.Finalized}, parts)
	require.NoError(t, err)
	defer finSub.Close()
	h.MarkFinalized(500, solana.Hash{})
	select {
	case b := <-finSub.C():
		require.Equal(t, uint64(500), b.Bank.Slot)
		require.Equal(t, SlotFinalized, b.Slot.Status)
		require.Len(t, b.Accounts, 1)
		require.Equal(t, payload, b.Accounts[0].Data)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for finalized cold bank")
	}
}

func TestColdAccountsRejectsCorruptAndOversizedDecodedLen(t *testing.T) {
	// Corrupt random bytes must fail decode cleanly without panicking.
	_, err := decodeColdAccounts([]byte{0xff, 0xff, 0xff, 0xff, 0x7f, 0x01, 0x02})
	require.Error(t, err)

	// Varint claiming 1 GiB decoded length (> coldMaxDecodedBytes) must be rejected
	// BEFORE allocating the output buffer.
	bomb := []byte{0x80, 0x80, 0x80, 0x80, 0x04, 0x00}
	_, err = decodeColdAccounts(bomb)
	require.Error(t, err)

	// uint64 wraparound payload on MFA4 header: count=1 and totalData=MaxUint64-66.
	// Must return a clean error instead of panicking in make([]byte, totalData).
	var wrapHdr [coldAccountHeaderBytes]byte
	copy(wrapHdr[0:4], coldAcctMagicUniform[:])
	binary.LittleEndian.PutUint32(wrapHdr[4:8], 1)
	binary.LittleEndian.PutUint64(wrapHdr[8:16], math.MaxUint64-uint64(coldAccountMinMetaBytes-1))
	binary.LittleEndian.PutUint32(wrapHdr[36:40], coldAccountMinMetaBytes)
	_, err = decodeColdAccounts(wrapHdr[:])
	require.Error(t, err)
}

func TestColdTxsRoundTripAndMalformedRejection(t *testing.T) {
	var sc coldAccountScratch
	key0 := solana.NewWallet().PublicKey()
	key1 := solana.NewWallet().PublicKey()
	altKey := solana.NewWallet().PublicKey()
	wKey := solana.NewWallet().PublicKey()
	rKey := solana.NewWallet().PublicKey()
	tx := &solana.Transaction{
		Signatures: []solana.Signature{{1, 2, 3}},
		Message: solana.Message{
			Header:          solana.MessageHeader{NumRequiredSignatures: 1},
			AccountKeys:     solana.PublicKeySlice{key0, key1},
			RecentBlockhash: solana.Hash{9, 8, 7},
			Instructions: []solana.CompiledInstruction{{
				ProgramIDIndex: 1,
				Accounts:       []uint16{0},
				Data:           []byte{1, 2, 3, 4},
			}},
			AddressTableLookups: solana.MessageAddressTableLookupSlice{{
				AccountKey:      altKey,
				WritableIndexes: []uint8{0},
				ReadonlyIndexes: []uint8{1},
			}},
		},
	}
	tx.Message.SetVersion(solana.MessageVersionV0)
	require.NoError(t, tx.Message.ResolveLookupsWith(solana.PublicKeySlice{wKey}, solana.PublicKeySlice{rKey}))

	txs := []TxEvent{
		{
			Bank:            BankID{Slot: 200, Gen: 2},
			Index:           0,
			Signature:       solana.Signature{1, 2, 3},
			Tx:              tx,
			Loaded:          LoadedAddresses{Writable: []solana.PublicKey{wKey}, Readonly: []solana.PublicKey{rKey}},
			IsVote:          false,
			Err:             []byte{8, 0, 0, 0, 1, 2},
			Fee:             5000,
			ComputeUnits:    12345,
			CostUnits:       16000,
			HasCostUnits:    true,
			PreBalances:     []uint64{1000, 2000, 3000, 4000},
			PostBalances:    []uint64{900, 2100, 3000, 4000},
			HasFullMetadata: true,
			LogMessages:     []string{"Program 11111111111111111111111111111111 invoke [1]", "Program 11111111111111111111111111111111 success"},
			InnerInstructions: []InnerInstructionGroup{{
				Index: 0,
				Instructions: []InnerInstruction{{
					ProgramIDIndex: 1,
					Accounts:       []uint8{0, 2},
					Data:           []byte{0xAA, 0xBB},
					StackHeight:    2,
				}},
			}},
			PreTokenBalances: []TokenBalance{{
				AccountIndex: 2,
				Mint:         key0,
				Owner:        key1,
				ProgramID:    solana.TokenProgramID,
				Amount:       500,
				Decimals:     6,
			}},
			PostTokenBalances: []TokenBalance{{
				AccountIndex: 2,
				Mint:         key0,
				Owner:        key1,
				ProgramID:    solana.TokenProgramID,
				Amount:       750,
				Decimals:     6,
			}},
			ReturnData: &ReturnData{ProgramID: key1, Data: []byte{0xDE, 0xAD}},
		},
		{
			Bank:            BankID{Slot: 200, Gen: 2},
			Index:           1,
			Signature:       solana.Signature{4, 5, 6},
			IsVote:          true,
			Fee:             5000,
			CostUnits:       3428,
			HasCostUnits:    true,
			HasFullMetadata: true,
			LogMessages:     []string{},
		},
	}

	blob := sc.encodeTxs(txs)
	require.NotEmpty(t, blob)
	got, err := decodeColdTxs(blob)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.True(t, got[0].Tx.Message.IsResolved())
	require.Equal(t, tx.Message.AccountKeys, got[0].Tx.Message.AccountKeys)
	require.Equal(t, txs[0].Loaded, got[0].Loaded)
	require.Equal(t, txs[0].LogMessages, got[0].LogMessages)
	require.Equal(t, txs[0].InnerInstructions, got[0].InnerInstructions)
	require.Equal(t, txs[0].PreTokenBalances, got[0].PreTokenBalances)
	require.Equal(t, txs[0].PostTokenBalances, got[0].PostTokenBalances)
	require.Equal(t, txs[0].ReturnData, got[0].ReturnData)
	require.Equal(t, txs[0].Err, got[0].Err)
	require.Equal(t, txs[0].CostUnits, got[0].CostUnits)
	require.NotNil(t, got[1].LogMessages)
	require.Empty(t, got[1].LogMessages)
	require.Nil(t, got[1].Tx)

	// Corrupt and bomb payloads must fail cleanly without panic or OOM.
	_, err = decodeColdTxs([]byte{0x80, 0x80, 0x80, 0x80, 0x04, 0x00})
	require.Error(t, err)
	var badCount [8]byte
	binary.LittleEndian.PutUint32(badCount[0:4], 1_000_000)
	_, err = decodeColdTxs(s2.Encode(nil, badCount[:]))
	require.Error(t, err)
	// 8-byte MFT2 header claiming millions of txs with zero chunks must fail
	// before allocating []TxEvent.
	var bombHdr [8]byte
	copy(bombHdr[0:4], coldTxMagicChunked[:])
	binary.LittleEndian.PutUint32(bombHdr[4:8], 4_000_000)
	_, err = decodeColdTxs(bombHdr[:])
	require.Error(t, err)

	// Multi-chunk MFT2 roundtrip with coldTxModeWire fallback (V1/forced wire)
	// must NOT alias chunkBuf across chunks.
	var wireTxs []TxEvent
	for i := 0; i < 6; i++ {
		payload := bytes.Repeat([]byte{byte(0x10 + i)}, 400)
		v0tx := &solana.Transaction{
			Signatures: []solana.Signature{{byte(i + 1)}},
			Message: solana.Message{
				Header:          solana.MessageHeader{NumRequiredSignatures: 1},
				AccountKeys:     solana.PublicKeySlice{{byte(i + 1)}, {9}},
				RecentBlockhash: solana.Hash{byte(i + 2)},
				Instructions: []solana.CompiledInstruction{{
					ProgramIDIndex: 1,
					Accounts:       []uint16{0},
					Data:           payload,
				}},
			},
		}
		// Set V0 version with an address table lookup so appendColdSolanaTx uses
		// coldTxModeWire, and add large logs to span >=2 256 KiB S2 chunks.
		v0tx.Message.SetVersion(solana.MessageVersionV0)
		v0tx.Message.AddressTableLookups = solana.MessageAddressTableLookupSlice{
			{AccountKey: solana.PublicKey{0x77}, WritableIndexes: []uint8{0}},
		}
		bigLogs := make([]string, 32)
		for j := range bigLogs {
			bigLogs[j] = "chunk-test-" + string(bytes.Repeat([]byte{'A' + byte(i)}, 2048))
		}
		wireTxs = append(wireTxs, TxEvent{
			Bank:            BankID{Slot: 99, Gen: 1},
			Index:           uint32(i),
			Signature:       solana.Signature{byte(i + 1)},
			Tx:              v0tx,
			HasFullMetadata: true,
			LogMessages:     bigLogs,
		})
	}
	multiBlob := sc.encodeTxs(wireTxs)
	require.NotEmpty(t, multiBlob)
	gotMulti, err := decodeColdTxs(multiBlob)
	require.NoError(t, err)
	require.Len(t, gotMulti, len(wireTxs))
	for i := range wireTxs {
		require.Equal(t, wireTxs[i].Tx.Message.Instructions[0].Data, gotMulti[i].Tx.Message.Instructions[0].Data, "tx %d instruction data must not be clobbered across MFT2 chunks", i)
		require.Equal(t, wireTxs[i].LogMessages[0], gotMulti[i].LogMessages[0])
	}
}

func TestAllNonVoteAndAllVoteUnionMatchesBoth(t *testing.T) {
	u, err := compileUnion(1, []map[string]Filter{
		{"nonvote": {AllTransactions: true}},
		{"vote": {AllVoteTransactions: true}},
	}, 4096)
	require.NoError(t, err)
	require.NotNil(t, u)
	require.True(t, u.MatchTx(nil, solana.Signature{}, false, false), "must match non-vote tx")
	require.True(t, u.MatchTx(nil, solana.Signature{}, false, true), "must match vote tx")

	// Single subscriber requesting both in one partition must match both.
	cs := compileSubscription(map[string]Filter{
		"both": {AllTransactions: true, AllVoteTransactions: true},
	})
	require.Len(t, cs.txParts, 1)
	require.True(t, cs.txParts[0].matches(&TxEvent{IsVote: false}))
	require.True(t, cs.txParts[0].matches(&TxEvent{IsVote: true}))
}

func TestSlowConsumerEvictionDuringRouterDeliveryDoesNotPanic(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AllowAllAccounts = true
	cfg.AllowAllTransactions = true
	cfg.SubscriberQueueMB = 1
	cfg.MaxBankCaptureMB = 16
	h := NewHub(cfg)
	defer h.Close()

	// Create 4 selective subscribers (meets invertedRouterMinSubs -> activates hubRouter).
	watchedAcct := solana.PublicKey{0x44}
	watchedSig := solana.Signature{0x55}
	subs := make([]*Subscription, 4)
	for i := range subs {
		s, err := h.Subscribe(context.Background(), "", Options{Level: bankview.Processed}, map[string]Filter{
			"sel": {
				Accounts:    []solana.PublicKey{watchedAcct},
				TxSignature: &watchedSig,
			},
		})
		require.NoError(t, err)
		subs[i] = s
		defer s.Close()
	}

	// Publish several large banks without draining subs so they overflow
	// SubscriberQueueMB (1 MiB) and evict mid-loop (4 -> 3 -> rebuildUnion clears router).
	big := bytes.Repeat([]byte{0x42}, 512<<10)
	for i := uint64(1); i <= 8; i++ {
		h.PublishBank(&CapturedBank{
			Bank:   BankID{Slot: i, Gen: i},
			Parent: i - 1,
			Union:  h.UnionFilter(),
			Accounts: []AccountEvent{{
				Bank:         BankID{Slot: i, Gen: i},
				Pubkey:       watchedAcct,
				Owner:        solana.PublicKey{1},
				Lamports:     100,
				WriteVersion: i,
				Data:         big,
			}},
			Txs: []TxEvent{{
				Bank:      BankID{Slot: i, Gen: i},
				Signature: watchedSig,
			}},
		})
	}
	require.Eventually(t, func() bool {
		return h.Metrics().SlowDisconnects.Load() == 4
	}, 2*time.Second, 5*time.Millisecond)
}

func TestColdAccountsChunkedMultiBankAndIncompressible(t *testing.T) {
	var sc coldAccountScratch

	// Build a deterministic pseudo-random incompressible 300 KiB payload (>256 KiB chunk target).
	incomp := make([]byte, 300<<10)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range incomp {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		incomp[i] = byte(x)
	}
	comp := bytes.Repeat([]byte{0x11, 0x22, 0x33, 0x44}, 40<<10) // 160 KiB highly compressible

	// Case 1: Single bank spanning multiple chunks (both compressible and raw-passthrough).
	singleBank := []AccountEvent{
		{
			Bank:         BankID{Slot: 777, Gen: 9},
			Pubkey:       solana.PublicKey{1},
			Owner:        solana.PublicKey{2},
			Signature:    solana.Signature{3},
			Lamports:     10,
			RentEpoch:    1,
			WriteVersion: 1,
			TxIndex:      0,
			Data:         comp,
		},
		{
			Bank:         BankID{Slot: 777, Gen: 9},
			Pubkey:       solana.PublicKey{4},
			Owner:        solana.PublicKey{5},
			Signature:    solana.Signature{6},
			Lamports:     20,
			RentEpoch:    2,
			WriteVersion: 2,
			TxIndex:      1,
			Executable:   true,
			Data:         incomp,
		},
		{
			Bank:         BankID{Slot: 777, Gen: 9},
			Pubkey:       solana.PublicKey{7},
			Owner:        solana.PublicKey{8},
			Lamports:     30,
			WriteVersion: 3,
			TxIndex:      -1,
			Data:         bytes.Repeat([]byte{0xAA}, 180<<10),
		},
	}
	blob := sc.encode(singleBank)
	require.Equal(t, "MFA4", string(blob[:4]))
	got, err := decodeColdAccounts(blob)
	require.NoError(t, err)
	require.Equal(t, singleBank, got)

	// Verify scratch buffers stay bounded well below full block size.
	require.LessOrEqual(t, cap(sc.raw), 512<<10)
	require.LessOrEqual(t, cap(sc.comp), 512<<10)

	// Case 2: Mixed banks (MFA5 format).
	mixed := append([]AccountEvent(nil), singleBank...)
	mixed[1].Bank = BankID{Slot: 778, Gen: 10}
	blob3 := sc.encode(mixed)
	require.Equal(t, "MFA5", string(blob3[:4]))
	got3, err := decodeColdAccounts(blob3)
	require.NoError(t, err)
	require.Equal(t, mixed, got3)

	// Case 3: Truncated and bomb headers must error cleanly without panic.
	_, err = decodeColdAccounts(blob[:10])
	require.Error(t, err)
	_, err = decodeColdAccounts(blob[:len(blob)-5])
	require.Error(t, err)
	badHdr := append([]byte(nil), blob[:coldAccountHeaderBytes]...)
	binary.LittleEndian.PutUint32(badHdr[4:8], 10_000_000) // absurd account count
	_, err = decodeColdAccounts(badHdr)
	require.Error(t, err)
	badOwner := append([]byte(nil), blob...)
	binary.LittleEndian.PutUint32(badOwner[32:36], coldMaxOwnerDict+1)
	_, err = decodeColdAccounts(badOwner)
	require.Error(t, err)
}
