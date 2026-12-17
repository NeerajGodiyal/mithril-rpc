package replay

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestIsSimpleVoteTransactionParity(t *testing.T) {
	require.False(t, isSimpleVoteTransaction(nil))

	// Valid simple vote: legacy, 1 or 2 signatures, single VoteProgram instruction.
	simple1 := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message: solana.Message{
			AccountKeys:  []solana.PublicKey{{1}, a.VoteProgramAddr},
			Instructions: []solana.CompiledInstruction{{ProgramIDIndex: 1}},
		},
	}
	require.True(t, isSimpleVoteTransaction(simple1))

	simple2 := &solana.Transaction{
		Signatures: []solana.Signature{{1}, {2}},
		Message: solana.Message{
			AccountKeys:  []solana.PublicKey{{1}, {2}, a.VoteProgramAddr},
			Instructions: []solana.CompiledInstruction{{ProgramIDIndex: 2}},
		},
	}
	require.True(t, isSimpleVoteTransaction(simple2))

	// ComputeBudget + Vote (2 instructions) is NOT a simple vote per Solana protocol rules.
	cbAndVote := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message: solana.Message{
			AccountKeys: []solana.PublicKey{{1}, a.ComputeBudgetProgramAddr, a.VoteProgramAddr},
			Instructions: []solana.CompiledInstruction{
				{ProgramIDIndex: 1},
				{ProgramIDIndex: 2},
			},
		},
	}
	require.False(t, isSimpleVoteTransaction(cbAndVote))

	// Transfer + Vote (spoofed vote) is NOT a simple vote.
	multiProg := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message: solana.Message{
			AccountKeys: []solana.PublicKey{{1}, a.SystemProgramAddr, a.VoteProgramAddr},
			Instructions: []solana.CompiledInstruction{
				{ProgramIDIndex: 1},
				{ProgramIDIndex: 2},
			},
		},
	}
	require.False(t, isSimpleVoteTransaction(multiProg))

	// 3 signatures is NOT a simple vote.
	threeSigs := &solana.Transaction{
		Signatures: []solana.Signature{{1}, {2}, {3}},
		Message: solana.Message{
			AccountKeys:  []solana.PublicKey{{1}, {2}, {3}, a.VoteProgramAddr},
			Instructions: []solana.CompiledInstruction{{ProgramIDIndex: 3}},
		},
	}
	require.False(t, isSimpleVoteTransaction(threeSigs))

	// V0 versioned message is NOT a simple vote.
	v0Msg := solana.Message{
		AccountKeys:  []solana.PublicKey{{1}, a.VoteProgramAddr},
		Instructions: []solana.CompiledInstruction{{ProgramIDIndex: 1}},
	}
	v0Msg.SetVersion(solana.MessageVersionV0)
	v0Tx := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message:    v0Msg,
	}
	require.False(t, isSimpleVoteTransaction(v0Tx))
}

type stubBVAccounts struct{}

func (stubBVAccounts) Generation() uint64                                { return 1 }
func (stubBVAccounts) LookupAt([32]byte, uint64) (*accounts.Account, bool) { return nil, false }
func (stubBVAccounts) ReadPublication() (uint64, uint64, bool)           { return 1, 0, true }
func (stubBVAccounts) GetDurable(solana.PublicKey) (*accounts.Account, error) {
	return nil, nil
}
func (stubBVAccounts) GetDurableBatch(_ context.Context, pks []solana.PublicKey, _ uint64) ([]*accounts.Account, error) {
	return make([]*accounts.Account, len(pks)), nil
}

func TestAttachFeedBankViewListenerDirectMarkDurableAndAsyncCapture(t *testing.T) {
	h := feed.NewHub(feed.DefaultConfig())
	defer h.Close()

	bv := &bankview.Publisher{}
	bv.Reset(stubBVAccounts{})
	AttachFeedBankViewListener(bv, h)

	k := solana.PublicKey{0x33}
	subFin, err := h.Subscribe(context.Background(), "fin", feed.Options{Level: bankview.Finalized}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subFin.Close()

	subDur, err := h.Subscribe(context.Background(), "dur", feed.Options{Level: bankview.Durable}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{k}},
	})
	require.NoError(t, err)
	defer subDur.Close()

	bid := solana.Hash{0x99}
	view := &bankview.View{Slot: 900, BlockID: bid, HasBlockID: true, Blockhash: solana.Hash{0x90}}
	bv.PublishProcessed(view)
	h.PublishBank(&feed.CapturedBank{
		Bank:       feed.BankID{Slot: 900, Gen: 1},
		Parent:     899,
		BlockID:    bid,
		HasBlockID: true,
		Blockhash:  view.Blockhash,
		Accounts:   []feed.AccountEvent{{Bank: feed.BankID{Slot: 900, Gen: 1}, Pubkey: k, WriteVersion: 1, Data: []byte{1}}},
		Union:      h.UnionFilter(),
	})

	// Immediately invoke direct MarkDurable without MarkFinalized (even while
	// PublishBank may still be in captureCh with RetainedBanks == 0).
	bv.MarkDurable(900)

	select {
	case b := <-subFin.C():
		require.Equal(t, uint64(900), b.Bank.Slot)
		require.Equal(t, feed.SlotFinalized, b.Slot.Status)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Finalized batch after direct MarkDurable")
	}
	select {
	case b := <-subDur.C():
		require.Equal(t, uint64(900), b.Bank.Slot)
		require.Equal(t, feed.SlotDurable, b.Slot.Status)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Durable batch after direct MarkDurable")
	}
}
