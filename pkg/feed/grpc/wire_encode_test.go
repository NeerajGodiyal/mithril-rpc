package grpc

import (
	"math"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func unmarshalRawUpdate(t *testing.T, bufs mem.BufferSlice) *geyserpb.SubscribeUpdate {
	t.Helper()
	raw := bufs.Materialize()
	var got geyserpb.SubscribeUpdate
	require.NoError(t, proto.Unmarshal(raw, &got))
	return &got
}

func u32Ptr(v uint32) *uint32 { return &v }
func u64Ptr(v uint64) *uint64 { return &v }
func strPtr(v string) *string { return &v }
func pkBytes(b byte) []byte   { k := solana.PublicKey{b}; return k[:] }

func TestWireEncodeParityAllUpdateKinds(t *testing.T) {
	now := time.Unix(1765500000, 123456789).UTC()
	tsProto := timestamppb.New(now)
	tsWire := mem.SliceBuffer(encodeCreatedAtSuffixWire(now))
	filters := []string{"f1", "f2"}
	filterWire := mem.SliceBuffer(encodeFilterPrefixWire(filters))

	pk := solana.PublicKey{1, 2, 3, 4}
	owner := solana.PublicKey{5, 6, 7, 8}
	sig := solana.Signature{9, 10, 11, 12}

	// 1. Account updates: small with sig, empty data without sig, large >1024B zero-copy split.
	largeData := make([]byte, 4096)
	for i := range largeData {
		largeData[i] = byte(i * 31)
	}
	acctCases := []struct {
		ev   feed.AccountEvent
		want *geyserpb.SubscribeUpdateAccountInfo
	}{
		{
			ev: feed.AccountEvent{
				Bank: feed.BankID{Slot: 42, Gen: 1}, Pubkey: pk, Owner: owner,
				Lamports: 1_234_567, Executable: true, RentEpoch: math.MaxUint64,
				Data: []byte{1, 2, 3, 4, 5}, WriteVersion: 99, TxIndex: 0, Signature: sig,
			},
			want: &geyserpb.SubscribeUpdateAccountInfo{
				Pubkey: pk[:], Owner: owner[:], Lamports: 1_234_567, Executable: true,
				RentEpoch: math.MaxUint64, Data: []byte{1, 2, 3, 4, 5}, WriteVersion: 99, TxnSignature: sig[:],
			},
		},
		{
			ev: feed.AccountEvent{
				Bank: feed.BankID{Slot: 0, Gen: 1}, Pubkey: pk, Owner: owner,
				WriteVersion: 100, TxIndex: -1,
			},
			want: &geyserpb.SubscribeUpdateAccountInfo{
				Pubkey: pk[:], Owner: owner[:], WriteVersion: 100,
			},
		},
		{
			ev: feed.AccountEvent{
				Bank: feed.BankID{Slot: 472665985, Gen: 2}, Pubkey: pk, Owner: owner,
				Lamports: 999_999_999, RentEpoch: 42, Data: largeData, WriteVersion: 101, TxIndex: 7, Signature: sig,
			},
			want: &geyserpb.SubscribeUpdateAccountInfo{
				Pubkey: pk[:], Owner: owner[:], Lamports: 999_999_999,
				RentEpoch: 42, Data: largeData, WriteVersion: 101, TxnSignature: sig[:],
			},
		},
	}
	for i, tc := range acctCases {
		parts := encodeAccountFieldWire(tc.ev.Bank.Slot, &tc.ev)
		if len(tc.ev.Data) > largeAccountZeroCopyThreshold {
			require.NotEmpty(t, parts.data, "large account must use zero-copy data buffer")
		}
		bufs := make(mem.BufferSlice, 0, 5)
		bufs = append(bufs, filterWire)
		bufs = parts.appendBuffers(bufs)
		bufs = append(bufs, tsWire)
		got := unmarshalRawUpdate(t, bufs)
		want := &geyserpb.SubscribeUpdate{
			Filters: filters,
			UpdateOneof: &geyserpb.SubscribeUpdate_Account{
				Account: &geyserpb.SubscribeUpdateAccount{Account: tc.want, Slot: tc.ev.Bank.Slot},
			},
			CreatedAt: tsProto,
		}
		require.True(t, proto.Equal(want, got), "account case %d mismatch:\nwant=%v\ngot=%v", i, want, got)
	}

	// 2. Transaction updates: full meta + v0 ALT + inner instrs + token balances (>2^53 & >22 dec) + error + return data, and lean non-meta.
	v0Tx := &solana.Transaction{
		Signatures: []solana.Signature{sig},
		Message: solana.Message{
			Header: solana.MessageHeader{
				NumRequiredSignatures:       1,
				NumReadonlySignedAccounts:   0,
				NumReadonlyUnsignedAccounts: 2,
			},
			AccountKeys:     []solana.PublicKey{pk, owner, solana.TokenProgramID, solana.WrappedSol},
			RecentBlockhash: solana.Hash{0xaa, 0xbb},
			Instructions: []solana.CompiledInstruction{{
				ProgramIDIndex: 2,
				Accounts:       []uint16{0, 1, 3},
				Data:           []byte{1, 2, 3, 4},
			}},
			AddressTableLookups: solana.MessageAddressTableLookupSlice{{
				AccountKey:      solana.PublicKey{0x55},
				WritableIndexes: []byte{1, 2},
				ReadonlyIndexes: []byte{3},
			}},
		},
	}
	v0Tx.Message.SetVersion(solana.MessageVersionV0)

	wantV0ProtoTx := &geyserpb.Transaction{
		Signatures: [][]byte{sig[:]},
		Message: &geyserpb.Message{
			Header: &geyserpb.MessageHeader{
				NumRequiredSignatures:       1,
				NumReadonlySignedAccounts:   0,
				NumReadonlyUnsignedAccounts: 2,
			},
			AccountKeys:     [][]byte{pk[:], owner[:], solana.TokenProgramID[:], solana.WrappedSol[:]},
			RecentBlockhash: v0Tx.Message.RecentBlockhash[:],
			Instructions: []*geyserpb.CompiledInstruction{{
				ProgramIdIndex: 2,
				Accounts:       []byte{0, 1, 3},
				Data:           []byte{1, 2, 3, 4},
			}},
			Versioned: true,
			AddressTableLookups: []*geyserpb.MessageAddressTableLookup{{
				AccountKey:      pkBytes(0x55),
				WritableIndexes: []byte{1, 2},
				ReadonlyIndexes: []byte{3},
			}},
		},
	}

	txCases := []struct {
		ev       feed.TxEvent
		wantInfo *geyserpb.SubscribeUpdateTransactionInfo
		wantTS   *geyserpb.SubscribeUpdateTransactionStatus
	}{
		{
			ev: feed.TxEvent{
				Bank: feed.BankID{Slot: 472665985, Gen: 3}, Index: 17, Signature: sig, Tx: v0Tx,
				Err: []byte{8, 0, 0, 0, 1, 0, 0, 0}, Fee: 5000, ComputeUnits: 0,
				PreBalances: []uint64{10000, 20000, 1, 0}, PostBalances: []uint64{5000, 20000, 1, 0},
				HasFullMetadata: true,
				Loaded: feed.LoadedAddresses{
					Writable: []solana.PublicKey{{4}, {5}},
					Readonly: []solana.PublicKey{{6}},
				},
				LogMessages: []string{"Program invoke [1]", "", "Program success"},
				InnerInstructions: []feed.InnerInstructionGroup{{
					Index: 0,
					Instructions: []feed.InnerInstruction{
						{ProgramIDIndex: 2, Accounts: []byte{0, 1}, Data: []byte{7, 8}, StackHeight: 2},
						{ProgramIDIndex: 3, Accounts: nil, Data: nil, StackHeight: 0},
					},
				}},
				PreTokenBalances: []feed.TokenBalance{
					{AccountIndex: 0, Mint: solana.WrappedSol, Owner: pk, ProgramID: solana.TokenProgramID, Amount: 1050000, Decimals: 6},
					{AccountIndex: 1, Mint: solana.PublicKey{0x77}, Owner: owner, ProgramID: solana.Token2022ProgramID, Amount: math.MaxUint64, Decimals: 9},
					{AccountIndex: 2, Mint: solana.PublicKey{0x88}, Owner: pk, ProgramID: solana.TokenProgramID, Amount: 0, Decimals: 6},
					{AccountIndex: 3, Mint: solana.PublicKey{0x99}, Owner: owner, ProgramID: solana.TokenProgramID, Amount: 42, Decimals: 25},
				},
				PostTokenBalances: []feed.TokenBalance{
					{AccountIndex: 0, Mint: solana.WrappedSol, Owner: pk, ProgramID: solana.TokenProgramID, Amount: 2050000, Decimals: 6},
				},
				ReturnData: &feed.ReturnData{ProgramID: owner, Data: []byte{0xde, 0xad, 0xbe, 0xef}},
			},
			wantInfo: &geyserpb.SubscribeUpdateTransactionInfo{
				Signature: sig[:], Index: 17, Transaction: wantV0ProtoTx,
				Meta: &geyserpb.TransactionStatusMeta{
					Err:          &geyserpb.TransactionError{Err: []byte{8, 0, 0, 0, 1, 0, 0, 0}},
					Fee:          5000,
					PreBalances:  []uint64{10000, 20000, 1, 0},
					PostBalances: []uint64{5000, 20000, 1, 0},
					InnerInstructions: []*geyserpb.InnerInstructions{{
						Index: 0,
						Instructions: []*geyserpb.InnerInstruction{
							{ProgramIdIndex: 2, Accounts: []byte{0, 1}, Data: []byte{7, 8}, StackHeight: u32Ptr(2)},
							{ProgramIdIndex: 3},
						},
					}},
					LogMessages: []string{"Program invoke [1]", "", "Program success"},
					PreTokenBalances: []*geyserpb.TokenBalance{
						{AccountIndex: 0, Mint: solana.WrappedSol.String(), Owner: pk.String(), ProgramId: solana.TokenProgramID.String(),
							UiTokenAmount: &geyserpb.UiTokenAmount{UiAmount: 1.05, Decimals: 6, Amount: "1050000", UiAmountString: "1.05"}},
						{AccountIndex: 1, Mint: solana.PublicKey{0x77}.String(), Owner: owner.String(), ProgramId: solana.Token2022ProgramID.String(),
							UiTokenAmount: &geyserpb.UiTokenAmount{UiAmount: 18446744073.709553, Decimals: 9, Amount: "18446744073709551615", UiAmountString: "18446744073.709551615"}},
						{AccountIndex: 2, Mint: solana.PublicKey{0x88}.String(), Owner: pk.String(), ProgramId: solana.TokenProgramID.String(),
							UiTokenAmount: &geyserpb.UiTokenAmount{UiAmount: 0, Decimals: 6, Amount: "0", UiAmountString: "0"}},
						{AccountIndex: 3, Mint: solana.PublicKey{0x99}.String(), Owner: owner.String(), ProgramId: solana.TokenProgramID.String(),
							UiTokenAmount: &geyserpb.UiTokenAmount{UiAmount: 4.2e-24, Decimals: 25, Amount: "42", UiAmountString: "0.0000000000000000000000042"}},
					},
					PostTokenBalances: []*geyserpb.TokenBalance{
						{AccountIndex: 0, Mint: solana.WrappedSol.String(), Owner: pk.String(), ProgramId: solana.TokenProgramID.String(),
							UiTokenAmount: &geyserpb.UiTokenAmount{UiAmount: 2.05, Decimals: 6, Amount: "2050000", UiAmountString: "2.05"}},
					},
					LoadedWritableAddresses: [][]byte{pkBytes(4), pkBytes(5)},
					LoadedReadonlyAddresses: [][]byte{pkBytes(6)},
					ReturnData:              &geyserpb.ReturnData{ProgramId: owner[:], Data: []byte{0xde, 0xad, 0xbe, 0xef}},
					ComputeUnitsConsumed:    u64Ptr(0),
				},
			},
			wantTS: &geyserpb.SubscribeUpdateTransactionStatus{
				Slot: 472665985, Signature: sig[:], Index: 17,
				Err: &geyserpb.TransactionError{Err: []byte{8, 0, 0, 0, 1, 0, 0, 0}},
			},
		},
		{
			ev: feed.TxEvent{
				Bank: feed.BankID{Slot: 472665985, Gen: 3}, Index: 0, Signature: sig, Tx: v0Tx,
				IsVote: true, Fee: 5000, ComputeUnits: 2100,
				PreBalances: []uint64{10000}, PostBalances: []uint64{5000}, HasFullMetadata: false,
			},
			wantInfo: &geyserpb.SubscribeUpdateTransactionInfo{
				Signature: sig[:], IsVote: true, Index: 0, Transaction: wantV0ProtoTx,
				Meta: &geyserpb.TransactionStatusMeta{
					Fee: 5000, PreBalances: []uint64{10000}, PostBalances: []uint64{5000},
					InnerInstructionsNone: true, LogMessagesNone: true, ReturnDataNone: true,
					ComputeUnitsConsumed: u64Ptr(2100),
				},
			},
			wantTS: &geyserpb.SubscribeUpdateTransactionStatus{
				Slot: 472665985, Signature: sig[:], IsVote: true, Index: 0,
			},
		},
	}
	for i, tc := range txCases {
		got := unmarshalRawUpdate(t, mem.BufferSlice{
			filterWire, mem.SliceBuffer(encodeTxFieldWire(tc.ev.Bank.Slot, &tc.ev)), tsWire,
		})
		want := &geyserpb.SubscribeUpdate{
			Filters: filters,
			UpdateOneof: &geyserpb.SubscribeUpdate_Transaction{
				Transaction: &geyserpb.SubscribeUpdateTransaction{Transaction: tc.wantInfo, Slot: tc.ev.Bank.Slot},
			},
			CreatedAt: tsProto,
		}
		require.True(t, proto.Equal(want, got), "tx case %d mismatch:\nwant=%v\ngot=%v", i, want, got)

		gotTS := unmarshalRawUpdate(t, mem.BufferSlice{
			filterWire, mem.SliceBuffer(encodeTxStatusFieldWire(&tc.ev)), tsWire,
		})
		wantTS := &geyserpb.SubscribeUpdate{
			Filters:     filters,
			UpdateOneof: &geyserpb.SubscribeUpdate_TransactionStatus{TransactionStatus: tc.wantTS},
			CreatedAt:   tsProto,
		}
		require.True(t, proto.Equal(wantTS, gotTS), "txStatus case %d mismatch", i)
	}

	// 3. Entry update
	ent := feed.EntryEvent{
		Bank: feed.BankID{Slot: 472665985, Gen: 1}, Index: 3, NumHashes: 12500,
		Hash: solana.Hash{0x11, 0x22}, ExecutedTransactionCount: 15, StartingTransactionIndex: 42,
	}
	gotEnt := unmarshalRawUpdate(t, mem.BufferSlice{
		filterWire, mem.SliceBuffer(encodeEntryFieldWire(&ent)), tsWire,
	})
	wantEnt := &geyserpb.SubscribeUpdate{
		Filters: filters,
		UpdateOneof: &geyserpb.SubscribeUpdate_Entry{
			Entry: &geyserpb.SubscribeUpdateEntry{
				Slot: ent.Bank.Slot, Index: ent.Index, NumHashes: ent.NumHashes, Hash: ent.Hash[:],
				ExecutedTransactionCount: ent.ExecutedTransactionCount, StartingTransactionIndex: ent.StartingTransactionIndex,
			},
		},
		CreatedAt: tsProto,
	}
	require.True(t, proto.Equal(wantEnt, gotEnt), "entry mismatch")

	// 4. BlockMeta update (including negative reward lamports and NumRewardPartitions)
	parts := uint64(4)
	meta := &feed.BlockMeta{
		Bank: feed.BankID{Slot: 472665985, Gen: 1}, Parent: 472665984,
		Blockhash: solana.Hash{0x33}, ParentBlockhash: solana.Hash{0x44},
		BlockHeight: 300_000_000, BlockTime: 1765500000, TxCount: 1500, EntriesCount: 64,
		NumRewardPartitions: &parts,
		Rewards: []feed.Reward{
			{Pubkey: pk, Lamports: 50000, PostBalance: 900000, RewardType: "Fee", Commission: ""},
			{Pubkey: owner, Lamports: -100, PostBalance: 800000, RewardType: "Voting", Commission: "5"},
		},
	}
	gotMeta := unmarshalRawUpdate(t, mem.BufferSlice{
		filterWire, mem.SliceBuffer(encodeBlockMetaFieldWire(meta)), tsWire,
	})
	wantMeta := &geyserpb.SubscribeUpdate{
		Filters: filters,
		UpdateOneof: &geyserpb.SubscribeUpdate_BlockMeta{
			BlockMeta: &geyserpb.SubscribeUpdateBlockMeta{
				Slot: meta.Bank.Slot, Blockhash: meta.Blockhash.String(),
				ParentSlot: meta.Parent, ParentBlockhash: meta.ParentBlockhash.String(),
				BlockTime:                &geyserpb.UnixTimestamp{Timestamp: meta.BlockTime},
				BlockHeight:              &geyserpb.BlockHeight{BlockHeight: meta.BlockHeight},
				ExecutedTransactionCount: meta.TxCount, EntriesCount: meta.EntriesCount,
				Rewards: &geyserpb.Rewards{
					NumPartitions: &geyserpb.NumPartitions{NumPartitions: parts},
					Rewards: []*geyserpb.Reward{
						{Pubkey: pk.String(), Lamports: 50000, PostBalance: 900000, RewardType: geyserpb.RewardType_Fee},
						{Pubkey: owner.String(), Lamports: -100, PostBalance: 800000, RewardType: geyserpb.RewardType_Voting, Commission: "5"},
					},
				},
			},
		},
		CreatedAt: tsProto,
	}
	require.True(t, proto.Equal(wantMeta, gotMeta), "blockMeta mismatch:\nwant=%v\ngot=%v", wantMeta, gotMeta)

	// 5. Slot updates (FIRST_SHRED_RECEIVED without parent, PROCESSED with parent=0, DEAD with DeadReason)
	slotCases := []struct {
		ev     feed.SlotEvent
		status geyserpb.SlotStatus
		want   *geyserpb.SubscribeUpdateSlot
	}{
		{
			ev:     feed.SlotEvent{Bank: feed.BankID{Slot: 100}, Parent: 0},
			status: geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED,
			want:   &geyserpb.SubscribeUpdateSlot{Slot: 100, Status: geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED},
		},
		{
			ev:     feed.SlotEvent{Bank: feed.BankID{Slot: 1}, Parent: 0},
			status: geyserpb.SlotStatus_SLOT_PROCESSED,
			want:   &geyserpb.SubscribeUpdateSlot{Slot: 1, Parent: u64Ptr(0), Status: geyserpb.SlotStatus_SLOT_PROCESSED},
		},
		{
			ev:     feed.SlotEvent{Bank: feed.BankID{Slot: 101}, Parent: 100, DeadReason: "fork switch"},
			status: geyserpb.SlotStatus_SLOT_DEAD,
			want:   &geyserpb.SubscribeUpdateSlot{Slot: 101, Parent: u64Ptr(100), Status: geyserpb.SlotStatus_SLOT_DEAD, DeadError: strPtr("fork switch")},
		},
	}
	for i, sc := range slotCases {
		gotSlot := unmarshalRawUpdate(t, mem.BufferSlice{
			filterWire, mem.SliceBuffer(encodeSlotFieldWire(sc.ev, sc.status)), tsWire,
		})
		wantSlot := &geyserpb.SubscribeUpdate{
			Filters:     filters,
			UpdateOneof: &geyserpb.SubscribeUpdate_Slot{Slot: sc.want},
			CreatedAt:   tsProto,
		}
		require.True(t, proto.Equal(wantSlot, gotSlot), "slot case %d mismatch", i)
	}

	// 6. Pong update
	gotPong := unmarshalRawUpdate(t, mem.BufferSlice{mem.SliceBuffer(encodePongFieldWire(77)), tsWire})
	wantPong := &geyserpb.SubscribeUpdate{
		UpdateOneof: &geyserpb.SubscribeUpdate_Pong{Pong: &geyserpb.SubscribeUpdatePong{Id: 77}},
		CreatedAt:   tsProto,
	}
	require.True(t, proto.Equal(wantPong, gotPong), "pong mismatch")
}

func BenchmarkWireEncodeTransactionAndAccount(b *testing.B) {
	pk := solana.PublicKey{1}
	owner := solana.PublicKey{2}
	sig := solana.Signature{3}
	acctEv := feed.AccountEvent{
		Bank: feed.BankID{Slot: 472665985, Gen: 1}, Pubkey: pk, Owner: owner,
		Lamports: 1000, Data: make([]byte, 165), WriteVersion: 7, TxIndex: 0, Signature: sig,
	}
	tx := &solana.Transaction{
		Signatures: []solana.Signature{sig},
		Message: solana.Message{
			Header:      solana.MessageHeader{NumRequiredSignatures: 1},
			AccountKeys: []solana.PublicKey{pk, owner, solana.TokenProgramID, solana.WrappedSol},
			Instructions: []solana.CompiledInstruction{{
				ProgramIDIndex: 2, Accounts: []uint16{0, 1, 3}, Data: []byte{1, 2, 3, 4},
			}},
		},
	}
	txEv := feed.TxEvent{
		Bank: feed.BankID{Slot: 472665985, Gen: 1}, Signature: sig, Tx: tx, HasFullMetadata: true,
		Loaded: feed.LoadedAddresses{
			Writable: []solana.PublicKey{{4}, {5}}, Readonly: []solana.PublicKey{{6}},
		},
		PreBalances: []uint64{10, 20, 30, 40}, PostBalances: []uint64{5, 25, 30, 40},
		InnerInstructions: []feed.InnerInstructionGroup{{
			Index: 0,
			Instructions: []feed.InnerInstruction{{
				ProgramIDIndex: 2, Accounts: []byte{0, 1}, Data: []byte{7, 8}, StackHeight: 2,
			}},
		}},
		PreTokenBalances: []feed.TokenBalance{{
			AccountIndex: 0, Mint: solana.WrappedSol, Owner: pk, ProgramID: solana.TokenProgramID, Amount: 1050000, Decimals: 6,
		}},
		PostTokenBalances: []feed.TokenBalance{{
			AccountIndex: 0, Mint: solana.WrappedSol, Owner: pk, ProgramID: solana.TokenProgramID, Amount: 2050000, Decimals: 6,
		}},
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = encodeAccountFieldWire(472665985, &acctEv)
		_ = encodeTxFieldWire(472665985, &txEv)
	}
}

func TestWireEncodeBlockAndServerPingParity(t *testing.T) {
	now := time.Unix(1776000000, 123456789).UTC()
	tsWire := mem.SliceBuffer(encodeCreatedAtSuffixWire(now))
	tsProto := timestamppb.New(now)
	filters := []string{"blk"}
	filterWire := mem.SliceBuffer(encodeFilterPrefixWire(filters))

	var pk, owner solana.PublicKey
	pk[0], owner[0] = 0x11, 0x22
	var sig solana.Signature
	sig[0] = 0x99
	partsNum := uint64(4)
	meta := &feed.BlockMeta{
		Bank: feed.BankID{Slot: 472665985, Gen: 1}, Parent: 472665984,
		Blockhash: solana.Hash{0xaa}, ParentBlockhash: solana.Hash{0xbb},
		BlockHeight: 333_000_000, BlockTime: 1776000000, TxCount: 1, EntriesCount: 1,
		NumRewardPartitions: &partsNum,
		Rewards: []feed.Reward{{
			Pubkey: pk, Lamports: 5000, PostBalance: 9000, RewardType: "fee", Commission: "5",
		}},
	}
	txEv := feed.TxEvent{
		Bank: meta.Bank, Index: 0, Signature: sig, Fee: 5000, ComputeUnits: 1200,
		PreBalances: []uint64{10000}, PostBalances: []uint64{5000},
	}
	acctEv := feed.AccountEvent{
		Bank: meta.Bank, Pubkey: pk, Owner: owner, Lamports: 5000,
		Data: []byte{1, 2, 3, 4}, WriteVersion: 77, TxIndex: 0, Signature: sig,
	}
	entEv := feed.EntryEvent{
		Bank: meta.Bank, Index: 0, NumHashes: 100, Hash: solana.Hash{0xcc},
		ExecutedTransactionCount: 1, StartingTransactionIndex: 0,
	}
	bu := &feed.BlockUpdate{
		PartNames: []string{"b:blk"}, Meta: meta, Txs: []feed.TxEvent{txEv},
		Accounts: []feed.AccountEvent{acctEv}, Entries: []feed.EntryEvent{entEv},
		ExecutedTxCount: 1, UpdatedAccountCount: 1, EntriesCount: 1,
	}
	gotBlk := unmarshalRawUpdate(t, mem.BufferSlice{
		filterWire, mem.SliceBuffer(encodeBlockFieldWire(bu)), tsWire,
	})
	wantBlk := &geyserpb.SubscribeUpdate{
		Filters: filters,
		UpdateOneof: &geyserpb.SubscribeUpdate_Block{
			Block: &geyserpb.SubscribeUpdateBlock{
				Slot: meta.Bank.Slot, Blockhash: meta.Blockhash.String(),
				Rewards: &geyserpb.Rewards{
					NumPartitions: &geyserpb.NumPartitions{NumPartitions: partsNum},
					Rewards: []*geyserpb.Reward{{
						Pubkey: pk.String(), Lamports: 5000, PostBalance: 9000,
						RewardType: geyserpb.RewardType_Fee, Commission: "5",
					}},
				},
				BlockTime:   &geyserpb.UnixTimestamp{Timestamp: meta.BlockTime},
				BlockHeight: &geyserpb.BlockHeight{BlockHeight: meta.BlockHeight},
				ParentSlot:  meta.Parent, ParentBlockhash: meta.ParentBlockhash.String(),
				ExecutedTransactionCount: 1,
				Transactions: []*geyserpb.SubscribeUpdateTransactionInfo{{
					Signature: sig[:], Index: 0,
					Meta: &geyserpb.TransactionStatusMeta{
						Fee: 5000, PreBalances: []uint64{10000}, PostBalances: []uint64{5000},
						InnerInstructionsNone: true, LogMessagesNone: true, ReturnDataNone: true,
						ComputeUnitsConsumed: u64Ptr(1200),
					},
				}},
				UpdatedAccountCount: 1,
				Accounts: []*geyserpb.SubscribeUpdateAccountInfo{{
					Pubkey: pk[:], Owner: owner[:], Lamports: 5000,
					Data: []byte{1, 2, 3, 4}, WriteVersion: 77, TxnSignature: sig[:],
				}},
				EntriesCount: 1,
				Entries: []*geyserpb.SubscribeUpdateEntry{{
					Slot: entEv.Bank.Slot, Index: entEv.Index, NumHashes: entEv.NumHashes,
					Hash: entEv.Hash[:], ExecutedTransactionCount: entEv.ExecutedTransactionCount,
					StartingTransactionIndex: entEv.StartingTransactionIndex,
				}},
			},
		},
		CreatedAt: tsProto,
	}
	require.True(t, proto.Equal(wantBlk, gotBlk), "block mismatch:\nwant=%v\ngot=%v", wantBlk, gotBlk)

	gotPing := unmarshalRawUpdate(t, mem.BufferSlice{mem.SliceBuffer(serverPingWire), tsWire})
	wantPing := &geyserpb.SubscribeUpdate{
		UpdateOneof: &geyserpb.SubscribeUpdate_Ping{Ping: &geyserpb.SubscribeUpdatePing{}},
		CreatedAt:   tsProto,
	}
	require.True(t, proto.Equal(wantPing, gotPing), "server ping mismatch:\nwant=%v\ngot=%v", wantPing, gotPing)
}

func TestTokenBalanceZeroPubkeySystemProgramPreserved(t *testing.T) {
	ev := &feed.TxEvent{
		Bank:            feed.BankID{Slot: 42, Gen: 1},
		Index:           0,
		Signature:       solana.Signature{1, 2, 3},
		HasFullMetadata: true,
		PreTokenBalances: []feed.TokenBalance{{
			AccountIndex: 1,
			Mint:         solana.PublicKey{9},
			Owner:        solana.SystemProgramID,
			ProgramID:    solana.TokenProgramID,
			Amount:       100,
			Decimals:     6,
		}},
		PostTokenBalances: []feed.TokenBalance{{
			AccountIndex: 1,
			Mint:         solana.PublicKey{9},
			Owner:        solana.SystemProgramID,
			ProgramID:    solana.TokenProgramID,
			Amount:       100,
			Decimals:     6,
		}},
	}
	raw := encodeTxFieldWire(42, ev)
	var upd geyserpb.SubscribeUpdate
	require.NoError(t, proto.Unmarshal(raw, &upd))
	tx := upd.GetTransaction().GetTransaction()
	require.NotNil(t, tx)
	require.Len(t, tx.Meta.PreTokenBalances, 1)
	require.Len(t, tx.Meta.PostTokenBalances, 1)
	require.Equal(t, solana.SystemProgramID.String(), tx.Meta.PreTokenBalances[0].Owner)
	require.Equal(t, solana.SystemProgramID.String(), tx.Meta.PostTokenBalances[0].Owner)
}
