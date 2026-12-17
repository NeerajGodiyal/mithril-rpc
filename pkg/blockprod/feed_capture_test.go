package blockprod

import (
	"context"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProducerWorkingBankFeedCaptureAndScratchIsolation(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		ResumeSlots:          16,
		MaxSubscribers:       8,
		SubscriberQueueMB:    8,
		MaxBankCaptureMB:     8,
	})
	replay.SetFeedHub(hub)
	t.Cleanup(func() {
		replay.SetFeedHub(nil)
		hub.Close()
	})

	votes := false
	sub, err := hub.Subscribe(context.Background(), "prod-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{txfixture.PayerPubkey(), txfixture.DestPubkey()}},
		"t": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	env := NewTestEnv(TestEnvConfig{})
	defer env.Close()

	// Scratch ExecuteBundle must NOT emit any feed events into producerFeedCaptures.
	scratchTx := mustSignedTransfer(t, 50_000)
	prepScratch, prepRes := env.Bank.PrepareBundle([]*solana.Transaction{scratchTx}, true)
	require.Equal(t, ForgeAccepted, prepRes.Result)
	execScratch := env.Bank.ExecuteBundle(prepScratch)
	require.Equal(t, ForgeAccepted, execScratch.result.Result)
	execScratch.Discard()

	// Forge a valid tx, then a committed bundle, and verify exact ordered feed capture.
	forgedTx := mustSignedTransfer(t, 1_000)
	res, reason := env.Bank.ForgeTransaction(forgedTx, 0)
	require.Equal(t, ForgeAccepted, res)
	require.Equal(t, costmodel.ExceedNone, reason)

	funded, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	bundleTx0 := signedBundleTx(t, nil, transferIx(2_000_000, txfixture.PayerPubkey(), funded.PublicKey()))
	bundleTx1 := signedBundleTx(t, []solana.PrivateKey{funded}, transferIx(300_000, funded.PublicKey(), txfixture.DestPubkey()))
	prepReal, prepRealRes := env.Bank.PrepareBundle([]*solana.Transaction{bundleTx0, bundleTx1}, true)
	require.Equal(t, ForgeAccepted, prepRealRes.Result)
	execReal := env.Bank.ExecuteBundle(prepReal)
	require.Equal(t, ForgeAccepted, execReal.result.Result)
	bundleRes := env.Bank.CommitBundle(execReal)
	require.Equal(t, ForgeAccepted, bundleRes.Result)

	produced := &b.Block{
		Slot:         env.SlotCtx.Slot,
		ParentSlot:   env.SlotCtx.ParentSlot,
		Transactions: []*solana.Transaction{forgedTx, bundleTx0, bundleTx1},
	}
	replay.RegisterLocalLeaderBlockCommit(env.SlotCtx, produced)
	commit, ok := replay.TakeLocalLeaderCommit(env.SlotCtx.Slot)
	require.True(t, ok)

	sealed := commit.SealFeedCapture(produced, nil)
	require.NotNil(t, sealed)
	// Scratch tx was never committed, so only the 3 committed txs exist.
	require.Len(t, sealed.Txs, 3)
	assert.Equal(t, uint32(0), sealed.Txs[0].Index)
	assert.Equal(t, uint32(1), sealed.Txs[1].Index)
	assert.Equal(t, uint32(2), sealed.Txs[2].Index)
	assert.Equal(t, forgedTx.Signatures[0], sealed.Txs[0].Signature)
	assert.Equal(t, bundleTx0.Signatures[0], sealed.Txs[1].Signature)
	assert.Equal(t, bundleTx1.Signatures[0], sealed.Txs[2].Signature)

	// Verify discarded WorkingBank cleans up its producer capture.
	aborted := NewTestEnv(TestEnvConfig{})
	res2, _ := aborted.Bank.ForgeTransaction(mustSignedTransfer(t, 123), 0)
	require.Equal(t, ForgeAccepted, res2)
	aborted.Bank.Close()
	aborted.Close()
	replay.RegisterLocalLeaderCommit(aborted.SlotCtx)
	abortedCommit, ok := replay.TakeLocalLeaderCommit(aborted.SlotCtx.Slot)
	require.True(t, ok)
	assert.Nil(t, abortedCommit.SealFeedCapture(&b.Block{Slot: aborted.SlotCtx.Slot}, nil))
}

func TestProducerForgeBundleEmitsFeedCapture(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		ResumeSlots:          16,
		MaxSubscribers:       4,
		SubscriberQueueMB:    8,
		MaxBankCaptureMB:     8,
	})
	replay.SetFeedHub(hub)
	t.Cleanup(func() {
		replay.SetFeedHub(nil)
		hub.Close()
	})

	votes := false
	sub, err := hub.Subscribe(context.Background(), "bundle-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"t": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	env := NewTestEnv(TestEnvConfig{})
	defer env.Close()

	funded, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	fund := signedBundleTx(t, nil, transferIx(2_000_000, txfixture.PayerPubkey(), funded.PublicKey()))
	spend := signedBundleTx(t, []solana.PrivateKey{funded}, transferIx(400_000, funded.PublicKey(), txfixture.DestPubkey()))

	got := env.Bank.ForgeBundle(BundleInput{Transactions: []*solana.Transaction{fund, spend}})
	require.Equal(t, ForgeAccepted, got.Result)

	produced := &b.Block{
		Slot:         env.SlotCtx.Slot,
		ParentSlot:   env.SlotCtx.ParentSlot,
		Transactions: []*solana.Transaction{fund, spend},
	}
	replay.RegisterLocalLeaderBlockCommit(env.SlotCtx, produced)
	commit, ok := replay.TakeLocalLeaderCommit(env.SlotCtx.Slot)
	require.True(t, ok)

	sealed := commit.SealFeedCapture(produced, nil)
	require.NotNil(t, sealed)
	require.Len(t, sealed.Txs, 2)
	assert.Equal(t, uint32(0), sealed.Txs[0].Index)
	assert.Equal(t, uint32(1), sealed.Txs[1].Index)
	assert.Equal(t, fund.Signatures[0], sealed.Txs[0].Signature)
	assert.Equal(t, spend.Signatures[0], sealed.Txs[1].Signature)
}
