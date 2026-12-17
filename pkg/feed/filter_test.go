package feed

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func testPubkey(b byte) solana.PublicKey {
	var pk solana.PublicKey
	pk[0] = b
	pk[31] = b
	return pk
}

func testSig(b byte) solana.Signature {
	var s solana.Signature
	s[0] = b
	s[63] = b
	return s
}

func boolPtr(v bool) *bool    { return &v }
func u64Ptr(v uint64) *uint64 { return &v }

func TestValidatePartsAndLimits(t *testing.T) {
	cfg := DefaultConfig()
	k1 := testPubkey(1)
	k2 := testPubkey(2)

	require.ErrorIs(t, ValidateParts(nil, cfg), ErrInvalidFilter)
	require.ErrorIs(t, ValidateParts(map[string]Filter{"empty": {}}, cfg), ErrInvalidFilter)
	require.ErrorIs(t, ValidateParts(map[string]Filter{"firehose_acct": {DataSize: u64Ptr(165)}}, cfg), ErrInvalidFilter)
	require.ErrorIs(t, ValidateParts(map[string]Filter{"firehose_tx": {Votes: boolPtr(false)}}, cfg), ErrInvalidFilter)
	require.ErrorIs(t, ValidateParts(map[string]Filter{"all_tx": {AllTransactions: true}}, cfg), ErrFilterLimit)

	cfgAll := cfg
	cfgAll.AllowAllTransactions = true
	require.NoError(t, ValidateParts(map[string]Filter{"all_tx": {AllTransactions: true}}, cfgAll))

	// Overflow checks on memcmp and slices.
	require.ErrorIs(t, ValidateParts(map[string]Filter{
		"bad_memcmp": {Accounts: []solana.PublicKey{k1}, Memcmp: []Memcmp{{Offset: math.MaxUint64 - 2, Bytes: []byte{1, 2, 3}}}},
	}, cfg), ErrInvalidFilter)
	require.ErrorIs(t, ValidateParts(map[string]Filter{
		"bad_slice": {Accounts: []solana.PublicKey{k1}, Slices: []DataSlice{{Offset: math.MaxUint64 - 1, Length: 5}}},
	}, cfg), ErrInvalidFilter)

	// Max 64 parts.
	tooMany := make(map[string]Filter, 65)
	for i := range 65 {
		tooMany[string(rune('A'+i/26))+string(rune('a'+i%26))] = Filter{Slots: true}
	}
	require.ErrorIs(t, ValidateParts(tooMany, cfg), ErrFilterLimit)

	// Key limit per subscriber.
	smallCfg := cfg
	smallCfg.MaxKeysPerSubscriber = 1
	require.ErrorIs(t, ValidateParts(map[string]Filter{
		"two_keys": {Accounts: []solana.PublicKey{k1, k2}},
	}, smallCfg), ErrFilterLimit)
}

func TestUnionAndExactAccountFilters(t *testing.T) {
	acctA := testPubkey(10)
	acctB := testPubkey(11)
	ownerX := testPubkey(20)
	sig1 := testSig(30)

	u, err := compileUnion(1, []map[string]Filter{{
		"z_part": {
			Accounts: []solana.PublicKey{acctA},
			Memcmp:   []Memcmp{{Offset: 2, Bytes: []byte{0xaa, 0xbb}}},
			Slices:   []DataSlice{{Offset: 1, Length: 4}},
		},
		"a_part": {
			Owners:            []solana.PublicKey{ownerX},
			TokenAccountState: boolPtr(true),
			Lamports:          []LamportsCmp{{Op: LamportsGt, Value: 100}},
			NoData:            true,
		},
	}}, 100)
	require.NoError(t, err)
	require.NotNil(t, u)
	require.True(t, u.MatchAccount(acctA, testPubkey(99)))
	require.True(t, u.MatchAccount(acctB, ownerX))
	require.False(t, u.MatchAccount(acctB, testPubkey(99)))
	require.False(t, u.MatchTx([]solana.PublicKey{acctA}, sig1, true, true))

	// Valid SPL token account owned by Tokenkeg, 165 bytes, initialized.
	tokenOwner := rpcindex.SPLTokenProgram
	tokenData := make([]byte, 165)
	tokenData[108] = 1
	mint50 := testPubkey(50)
	copy(tokenData[0:32], mint50[:])

	sub := compileSubscription(map[string]Filter{
		"z_part": {
			Accounts: []solana.PublicKey{acctA},
			Memcmp:   []Memcmp{{Offset: 2, Bytes: []byte{0xaa, 0xbb}}},
			Slices:   []DataSlice{{Offset: 1, Length: 3}},
		},
		"a_part": {
			Owners:            []solana.PublicKey{ownerX},
			TokenAccountState: boolPtr(true),
			Lamports:          []LamportsCmp{{Op: LamportsGt, Value: 100}},
			NoData:            true,
		},
		"tok_part": {
			Owners:            []solana.PublicKey{tokenOwner},
			TokenAccountState: boolPtr(true),
		},
	})
	// Sorted part names: a_part (bit 0), tok_part (bit 1), z_part (bit 2).
	require.Equal(t, []string{"a_part", "tok_part", "z_part"}, sub.partNames)

	cb := &CapturedBank{
		Bank: BankID{Slot: 10, Gen: 1},
		Accounts: []AccountEvent{
			{Pubkey: acctA, Owner: ownerX, Lamports: 50, Data: []byte{0x11, 0x22, 0xaa, 0xbb, 0x33}, WriteVersion: 1, TxIndex: 0, Signature: sig1},
			{Pubkey: acctB, Owner: tokenOwner, Lamports: 1000, Data: tokenData, WriteVersion: 2, TxIndex: -1},
			// Short data for memcmp at end must not panic or match z_part.
			{Pubkey: acctA, Owner: testPubkey(99), Lamports: 10, Data: []byte{0x11, 0x22, 0xaa}, WriteVersion: 3, TxIndex: 1, Signature: sig1},
		},
	}

	batch := sub.buildBatch(cb, bankview.Processed, SlotProcessed, "")
	require.Len(t, batch.Accounts, 2)
	// First matched only z_part (lamports=50 fails a_part > 100; tokenOwner mismatch).
	require.Equal(t, PartMask(1<<2), batch.AccountParts[0])
	require.Equal(t, []byte{0x22, 0xaa, 0xbb}, batch.Accounts[0].Data)
	// Second matched tok_part.
	require.Equal(t, PartMask(1<<1), batch.AccountParts[1])
	require.Len(t, batch.Accounts[1].Data, 165)

	// Uninitialized token account must NOT match TokenAccountState=true.
	uninit := make([]byte, 165)
	uninit[108] = 0
	require.False(t, isValidTokenAccountState(tokenOwner, 1000, uninit))
	// Token-2022 mint padded to 170 bytes with account type 1 must NOT match.
	t22Mint := make([]byte, 170)
	t22Mint[108] = 1
	t22Mint[165] = 1
	require.False(t, isValidTokenAccountState(rpcindex.Token2022Program, 1000, t22Mint))
	// Token-2022 account with extension marker byte 2 MUST match.
	t22Acct := make([]byte, 170)
	t22Acct[108] = 1
	t22Acct[165] = 2
	require.True(t, isValidTokenAccountState(rpcindex.Token2022Program, 1000, t22Acct))
}

func TestTxFilterAllNonVoteAndExactPredicates(t *testing.T) {
	kInc := testPubkey(1)
	kReq := testPubkey(2)
	kExc := testPubkey(3)
	kLoaded := testPubkey(4)
	sigVote := testSig(10)
	sigNonVote := testSig(11)

	u, err := compileUnion(1, []map[string]Filter{{
		"all": {AllTransactions: true},
	}}, 100)
	require.NoError(t, err)
	// Votes never match allTx.
	require.False(t, u.MatchTx([]solana.PublicKey{kInc}, sigVote, true, true))
	require.True(t, u.MatchTx([]solana.PublicKey{kInc}, sigNonVote, true, false))

	sub := compileSubscription(map[string]Filter{
		"f": {
			TxInclude:  []solana.PublicKey{kInc},
			TxRequired: []solana.PublicKey{kReq},
			TxExclude:  []solana.PublicKey{kExc},
			Votes:      boolPtr(false),
			Failed:     boolPtr(true),
		},
	})
	mkTx := func(static []solana.PublicKey, loaded LoadedAddresses, vote, failed bool) *TxEvent {
		var errBytes []byte
		if failed {
			errBytes = make([]byte, 4)
			binary.LittleEndian.PutUint32(errBytes, 2)
		}
		return &TxEvent{
			Tx:     &solana.Transaction{Message: solana.Message{AccountKeys: static}},
			Loaded: loaded,
			IsVote: vote,
			Err:    errBytes,
		}
	}
	// Matches when include + required (via loaded) present, exclude absent, non-vote, failed.
	require.True(t, sub.txParts[0].matches(mkTx([]solana.PublicKey{kInc}, LoadedAddresses{Writable: []solana.PublicKey{kReq}}, false, true)))
	// Excluded key in loaded readonly rejects.
	require.False(t, sub.txParts[0].matches(mkTx([]solana.PublicKey{kInc, kReq}, LoadedAddresses{Readonly: []solana.PublicKey{kExc}}, false, true)))
	// Missing required rejects.
	require.False(t, sub.txParts[0].matches(mkTx([]solana.PublicKey{kInc, kLoaded}, LoadedAddresses{}, false, true)))
	// Success tx fails Failed=true filter.
	require.False(t, sub.txParts[0].matches(mkTx([]solana.PublicKey{kInc, kReq}, LoadedAddresses{}, false, false)))
}

func TestApplySlicesShortData(t *testing.T) {
	data := []byte{1, 2, 3, 4, 5}
	require.Equal(t, []byte{2, 3, 5}, ApplySlices(data, []DataSlice{{Offset: 1, Length: 2}, {Offset: 4, Length: 10}}))
	require.Nil(t, ApplySlices(data, []DataSlice{{Offset: 5, Length: 2}}))
}

func TestPubkeySetCorrectnessAndCollisions(t *testing.T) {
	empty := newPubkeySet(nil)
	require.Equal(t, 0, empty.len())
	require.False(t, empty.has(testPubkey(1)))

	// Keys sharing identical first 8 and last 8 bytes (deliberate hash collision).
	var colA, colB, colMiss solana.PublicKey
	copy(colA[:8], []byte{1, 2, 3, 4, 5, 6, 7, 8})
	copy(colA[24:], []byte{9, 8, 7, 6, 5, 4, 3, 2})
	colB = colA
	colB[16] = 0x77
	colMiss = colA
	colMiss[16] = 0x99

	keys := []solana.PublicKey{colA, colB, colA} // duplicate colA
	for i := 0; i < 10_000; i++ {
		var k solana.PublicKey
		binary.LittleEndian.PutUint64(k[:8], uint64(i+100))
		binary.LittleEndian.PutUint64(k[24:], uint64(i*7+1))
		keys = append(keys, k)
	}
	set := newPubkeySet(keys)
	require.Equal(t, 10_002, set.len())
	require.True(t, set.has(colA))
	require.True(t, set.has(colB))
	require.False(t, set.has(colMiss))

	for i := 0; i < 10_000; i++ {
		var k solana.PublicKey
		binary.LittleEndian.PutUint64(k[:8], uint64(i+100))
		binary.LittleEndian.PutUint64(k[24:], uint64(i*7+1))
		require.True(t, set.has(k))
		k[12] = 0xAA
		require.False(t, set.has(k))
	}
}

func BenchmarkPubkeySetVsMap(b *testing.B) {
	const numKeys = 10_000
	keys := make([]solana.PublicKey, numKeys)
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:8], uint64(i+1))
		binary.LittleEndian.PutUint64(keys[i][24:], uint64(i*131+7))
	}
	misses := make([]solana.PublicKey, 1024)
	for i := range misses {
		binary.LittleEndian.PutUint64(misses[i][:8], uint64(1_000_000+i))
	}

	m := make(map[solana.PublicKey]struct{}, numKeys)
	for _, k := range keys {
		m[k] = struct{}{}
	}
	set := newPubkeySet(keys)

	b.Run("Map/Miss", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, ok := m[misses[i&1023]]; ok {
				b.Fatal("unexpected hit")
			}
		}
	})
	b.Run("PubkeySet/Miss", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if set.has(misses[i&1023]) {
				b.Fatal("unexpected hit")
			}
		}
	})
	b.Run("Map/Hit", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, ok := m[keys[i%numKeys]]; !ok {
				b.Fatal("unexpected miss")
			}
		}
	})
	b.Run("PubkeySet/Hit", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if !set.has(keys[i%numKeys]) {
				b.Fatal("unexpected miss")
			}
		}
	})
}

func TestValidatePartsSliceLimitAndLamportsOp(t *testing.T) {
	k := testPubkey(1)
	tooManySlices := make([]DataSlice, maxSlicesPerFilter+1)
	for i := range tooManySlices {
		tooManySlices[i] = DataSlice{Offset: 0, Length: 4}
	}
	err := ValidateParts(map[string]Filter{
		"s": {Accounts: []solana.PublicKey{k}, Slices: tooManySlices},
	}, DefaultConfig())
	require.ErrorIs(t, err, ErrFilterLimit)

	err = ValidateParts(map[string]Filter{
		"l": {Accounts: []solana.PublicKey{k}, Lamports: []LamportsCmp{{Op: LamportsOp(99), Value: 1}}},
	}, DefaultConfig())
	require.ErrorIs(t, err, ErrInvalidFilter)

	big := make([]byte, 2<<20)
	slices := make([]DataSlice, 16)
	for i := range slices {
		slices[i] = DataSlice{Offset: 0, Length: uint64(len(big))}
	}
	sliced := ApplySlices(big, slices)
	require.Equal(t, maxSliceOutputBytes, len(sliced))
}

func TestUnionFilterCoversAllAccountsAndAllTransactions(t *testing.T) {
	k := testPubkey(7)
	nonVote := false
	voteOnly := true

	uAllAcct, err := CompilePartsUnion(map[string]Filter{
		"all": {AllAccounts: true},
	}, 1000)
	require.NoError(t, err)
	specificAcct := map[string]Filter{
		"one": {Accounts: []solana.PublicKey{k}},
	}
	uSpecificAcct, err := CompilePartsUnion(specificAcct, 1000)
	require.NoError(t, err)
	require.True(t, uAllAcct.Covers(specificAcct), "AllAccounts union must cover specific account filters")
	require.False(t, uSpecificAcct.Covers(map[string]Filter{"all": {AllAccounts: true}}))

	uAllTx, err := CompilePartsUnion(map[string]Filter{
		"all": {AllTransactions: true},
	}, 1000)
	require.NoError(t, err)
	specificNonVote := map[string]Filter{
		"one": {TxInclude: []solana.PublicKey{k}, Votes: &nonVote},
	}
	uSpecificTx, err := CompilePartsUnion(specificNonVote, 1000)
	require.NoError(t, err)
	require.True(t, uAllTx.Covers(specificNonVote), "AllTransactions union must cover non-vote tx filters")
	require.False(t, uSpecificTx.Covers(map[string]Filter{"all": {AllTransactions: true}}))

	uVoteTx, err := CompilePartsUnion(map[string]Filter{
		"votes": {AllVoteTransactions: true},
	}, 1000)
	require.NoError(t, err)
	specificVote := map[string]Filter{
		"one_vote": {TxInclude: []solana.PublicKey{k}, Votes: &voteOnly},
	}
	require.True(t, uVoteTx.Covers(specificVote), "AllVoteTransactions union must cover vote-only tx filters")
	require.False(t, uVoteTx.Covers(specificNonVote), "AllVoteTransactions union must not cover non-vote tx filters")
}
