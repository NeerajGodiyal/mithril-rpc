package replay

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/gagliardetto/solana-go/programs/token"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func installTestFeedHubWithCfg(t *testing.T, cfg feed.Config) (*feed.Hub, *bankview.Publisher) {
	t.Helper()
	hub := feed.NewHub(cfg)
	bv := &bankview.Publisher{}
	bv.Reset(&testBankViewAccts{})
	SetFeedHub(hub)
	SetFeedBankViews(bv)
	AttachFeedBankViewListener(bv, hub)
	feedCaptures.reset()
	producerFeedCaptures.reset()
	t.Cleanup(func() {
		AttachFeedBankViewListener(bv, nil)
		SetFeedHub(nil)
		SetFeedBankViews(nil)
		feedCaptures.reset()
		producerFeedCaptures.reset()
		hub.Close()
	})
	return hub, bv
}

func installTestFeedHub(t *testing.T) (*feed.Hub, *bankview.Publisher) {
	return installTestFeedHubWithCfg(t, feed.Config{
		AllowAllTransactions: true,
		ResumeSlots:          64,
		MaxSubscribers:       16,
		SubscriberQueueMB:    16,
		MaxBankCaptureMB:     32,
	})
}

func drainBatches(t *testing.T, ch <-chan *feed.Batch, count int) []*feed.Batch {
	t.Helper()
	var out []*feed.Batch
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for len(out) < count {
		select {
		case batch, ok := <-ch:
			require.True(t, ok, "subscription closed early at %d/%d batches", len(out), count)
			out = append(out, batch)
		case <-deadline.C:
			t.Fatalf("timed out waiting for batch (%d/%d received)", len(out), count)
		}
	}
	return out
}

func signFixtureTx(t *testing.T, signers []solana.PrivateKey, ixs ...solana.Instruction) *solana.Transaction {
	t.Helper()
	tx, err := solana.NewTransaction(ixs, txfixture.TestBlockhash(), solana.TransactionPayer(txfixture.PayerPubkey()))
	require.NoError(t, err)
	allKeys := append([]solana.PrivateKey{txfixture.PayerPrivateKey()}, signers...)
	_, err = tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		for i := range allKeys {
			if allKeys[i].PublicKey() == pk {
				return &allKeys[i]
			}
		}
		return nil
	})
	require.NoError(t, err)
	return tx
}

func TestFeedCaptureReplayWritesClosedQuietFailedAndForkSwitch(t *testing.T) {
	hub, bv := installTestFeedHub(t)
	env := newLifecycleEnv(t)

	// Add a closeable account and an untouched quiet account.
	closerKey, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	closer := closerKey.PublicKey()
	quiet := solana.PublicKey{0x91, 0x92}

	require.NoError(t, env.durable.SetAccountWithoutLock(closer, &accounts.Account{
		Key: closer, Lamports: 500_000, Owner: addresses.SystemProgramAddr, RentEpoch: ^uint64(0),
	}))
	require.NoError(t, env.durable.SetAccountWithoutLock(quiet, &accounts.Account{
		Key: quiet, Lamports: 1_000_000, Owner: addresses.SystemProgramAddr, Data: []byte("quiet"), RentEpoch: ^uint64(0),
	}))

	// Repeated writes to dest, closing transfer from closer -> dest, and an instruction failure.
	tx0 := signFixtureTx(t, nil, system.NewTransferInstruction(10_000, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	tx1 := signFixtureTx(t, nil, system.NewTransferInstruction(20_000, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	tx2Close := signFixtureTx(t, []solana.PrivateKey{closerKey}, system.NewTransferInstruction(500_000, closer, txfixture.DestPubkey()).Build())
	tx3Fail := signFixtureTx(t, nil, system.NewTransferInstruction(999_999_999_999, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	txs := []*solana.Transaction{tx0, tx1, tx2Close, tx3Fail}

	votes := false
	sub, err := hub.Subscribe(context.Background(), "replay-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"accts": {
			Accounts: []solana.PublicKey{
				txfixture.PayerPubkey(),
				txfixture.DestPubkey(),
				closer,
				quiet,
				sealevel.SysvarClockAddr,
			},
		},
		"txs": {
			AllTransactions: true,
			Votes:           &votes,
		},
		"slots": {Slots: true},
		"meta":  {BlockMeta: true},
	})
	require.NoError(t, err)
	defer sub.Close()

	block := env.block(txs)
	block.MarkTransactionSignaturesVerified()
	tail := &lifecycleTail{durable: env.durable}
	slotCtx, err := processBlock(env.acctsDb, block, env.epochSchedule, 1, nil, &persistedTracker{}, tail, NewTransactionStatusCache(), false, env.parent, nil)
	require.NoError(t, err)

	fc := feedCaptures.take(slotCtx)
	require.NotNil(t, fc)

	view := newBankView(block, slotCtx, 4)
	bv.PublishProcessed(view)
	sealed := fc.seal(block, view)
	require.NotNil(t, sealed)
	gen1 := sealed.Bank.Gen
	hub.PublishBank(sealed)

	batches := drainBatches(t, sub.C(), 1)
	bankBatch := batches[0]
	require.Equal(t, bankview.Processed, bankBatch.Level)
	require.Equal(t, lifecycleSlot, bankBatch.Bank.Slot)
	require.Equal(t, gen1, bankBatch.Bank.Gen)
	require.Len(t, bankBatch.Txs, 4)
	require.NotNil(t, bankBatch.Meta)
	require.Equal(t, uint64(4), bankBatch.Meta.TxCount)

	// Check failed tx Solana bincode error & pre/post balances.
	assert.Empty(t, bankBatch.Txs[0].Err)
	assert.Empty(t, bankBatch.Txs[1].Err)
	assert.Empty(t, bankBatch.Txs[2].Err)
	idx0 := uint8(0)
	wantFailErr := EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:        TransactionErrorInstructionError,
		InstructionIndex: &idx0,
		InstructionError: sealevel.InstrErrCustomCode{Code: 1}, // System ResultWithNegativeLamports
	})
	assert.NotEmpty(t, bankBatch.Txs[3].Err)
	assert.Equal(t, wantFailErr, bankBatch.Txs[3].Err)
	assert.Equal(t, uint64(5_000), bankBatch.Txs[3].Fee)

	// Verify account events: strictly increasing WriteVersion, closed account emitted with 0 lamports,
	// quiet account absent, bank-end Clock sysvar emitted with TxIndex == -1.
	var prevWV uint64
	destCount := 0
	sawClosed := false
	sawClock := false
	for _, ev := range bankBatch.Accounts {
		assert.Greater(t, ev.WriteVersion, prevWV, "WriteVersion must strictly increase within a bank")
		prevWV = ev.WriteVersion
		assert.NotEqual(t, quiet, ev.Pubkey, "quiet account must never be emitted")
		if ev.Pubkey == txfixture.DestPubkey() {
			destCount++
			assert.NotEqual(t, int32(-1), ev.TxIndex, "deduplicated bank-end write must not emit TxIndex=-1")
		}
		if ev.Pubkey == closer {
			sawClosed = true
			assert.Equal(t, uint64(0), ev.Lamports)
		}
		if ev.Pubkey == sealevel.SysvarClockAddr {
			sawClock = true
			assert.Equal(t, int32(-1), ev.TxIndex)
		}
	}
	assert.Equal(t, 3, destCount, "tx0 + tx1 + tx2 writes to dest, deduplicated at bank end")
	assert.True(t, sawClosed)
	assert.True(t, sawClock)

	// Fork switch emits SlotDead, then replacement bank gets new Gen.
	bv.Abandon(lifecycleSlot)
	deadBatches := drainBatches(t, sub.C(), 1)
	require.Equal(t, feed.SlotDead, deadBatches[0].Slot.Status)
	require.Equal(t, lifecycleSlot, deadBatches[0].Bank.Slot)

	fc2 := openFeedBlockCapture(lifecycleSlot, lifecycleParentSlot, 0)
	require.NotNil(t, fc2)
	sealed2 := fc2.seal(block, view)
	require.Greater(t, sealed2.Bank.Gen, gen1)
}

func TestFeedCaptureBankEndDeduplicationAndImmutableBuffer(t *testing.T) {
	hub, _ := installTestFeedHub(t)
	dupKey := solana.PublicKey{0x41}
	bankEndKey := solana.PublicKey{0x42}
	sub, err := hub.Subscribe(context.Background(), "bankend-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{dupKey, bankEndKey}},
	})
	require.NoError(t, err)
	defer sub.Close()

	fc := openFeedBlockCapture(77, 76, 1)
	require.NotNil(t, fc)
	data0 := []byte{10, 20, 30}
	dupAcct := &accounts.Account{Key: dupKey, Lamports: 500, Owner: addresses.SystemProgramAddr, Data: data0, RentEpoch: ^uint64(0)}
	ev, cost := cloneAccountEvent(fc.bank, dupAcct, nextFeedWriteVersion(), 0, solana.Signature{1})
	require.True(t, fc.chargeBytes(cost))
	fc.txSlots[0].accounts = append(fc.txSlots[0].accounts, ev)

	// Bank-end scan sees identical dupAcct (must skip) and mutable bankEndAcct (must clone).
	endData := []byte{1, 2, 3, 4}
	endAcct := &accounts.Account{Key: bankEndKey, Lamports: 777, Owner: addresses.SystemProgramAddr, Data: endData, RentEpoch: ^uint64(0)}
	fc.recordBankEndAccounts([]*accounts.Account{dupAcct, endAcct})
	data0[0] = 0xFF
	endData[0] = 0xAA

	sealed := fc.seal(&b.Block{Slot: 77, ParentSlot: 76}, nil)
	hub.PublishBank(sealed)
	got := drainBatches(t, sub.C(), 1)[0]
	require.Len(t, got.Accounts, 2)
	assert.Equal(t, dupKey, got.Accounts[0].Pubkey)
	assert.Equal(t, int32(0), got.Accounts[0].TxIndex)
	assert.Equal(t, []byte{10, 20, 30}, got.Accounts[0].Data)
	assert.Equal(t, bankEndKey, got.Accounts[1].Pubkey)
	assert.Equal(t, int32(-1), got.Accounts[1].TxIndex)
	assert.Equal(t, []byte{1, 2, 3, 4}, got.Accounts[1].Data)
}

func TestFeedCaptureFailedDurableNonceAndSIMD0290NoOp(t *testing.T) {
	hub, _ := installTestFeedHub(t)
	payer := solana.PublicKey{0x01}
	nonce := solana.PublicKey{0x02}
	votes := false
	sub, err := hub.Subscribe(context.Background(), "nonce-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{payer, nonce}},
		"t": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	fc := openFeedBlockCapture(50, 49, 2)
	require.NotNil(t, fc)

	slotCtx := &sealevel.SlotCtx{
		Slot:     50,
		Accounts: accounts.NewMemAccounts(),
	}
	require.NoError(t, slotCtx.SetAccount(payer, &accounts.Account{Key: payer, Lamports: 100_000}))
	require.NoError(t, slotCtx.SetAccount(nonce, &accounts.Account{Key: nonce, Lamports: 200_000, Data: []byte("new-nonce")}))

	txNonce := signFixtureTx(t, nil, system.NewTransferInstruction(1, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	txNoOp := signFixtureTx(t, nil, system.NewTransferInstruction(2, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())

	s0 := fc.txSlot(0)
	require.True(t, s0.begin(txNonce))
	pre0 := make([]uint64, len(txNonce.Message.AccountKeys))
	pre0[0] = 105_000
	s0.setPreBalances(pre0, slotCtx, txNonce)
	payerAcct, err := slotCtx.GetAccount(payer)
	require.NoError(t, err)
	idx0 := uint8(0)
	txErr0 := &TransactionError{
		ErrorType:        TransactionErrorInstructionError,
		InstructionIndex: &idx0,
		InstructionError: sealevel.InstrErrCustomCode{Code: 9},
	}
	s0.recordFailedCommit(slotCtx, txNonce, payerAcct, nonce, true, &fees.TxFeeInfo{TotalFee: 5_000}, 300, txErr0)

	s1 := fc.txSlot(1)
	require.True(t, s1.begin(txNoOp))
	pre1 := []uint64{888_000, 999_000, 1}
	s1.setPreBalances(pre1, slotCtx, txNoOp)
	txErr1 := &TransactionError{ErrorType: TransactionErrorInsufficientFundsForFee}
	s1.recordNoOp(slotCtx, txNoOp, &fees.TxFeeInfo{TotalFee: 5_000}, 150, txErr1)

	block := &b.Block{Slot: 50, ParentSlot: 49, Transactions: []*solana.Transaction{txNonce, txNoOp}}
	sealed := fc.seal(block, nil)
	require.NotNil(t, sealed)
	hub.PublishBank(sealed)

	got := drainBatches(t, sub.C(), 1)[0]
	require.Len(t, got.Txs, 2)
	assert.Equal(t, EncodeTransactionErrorBincode(txErr0), got.Txs[0].Err)
	assert.Equal(t, EncodeTransactionErrorBincode(txErr1), got.Txs[1].Err)
	assert.Equal(t, got.Txs[1].PreBalances, got.Txs[1].PostBalances)
	require.Len(t, got.Accounts, 2, "only payer and advanced nonce emit account updates")
	assert.Equal(t, payer, got.Accounts[0].Pubkey)
	assert.Equal(t, nonce, got.Accounts[1].Pubkey)
}

func TestFeedCaptureFRODOEarlyExecutionAndZeroCostDisabledPath(t *testing.T) {
	// Zero-cost when disabled.
	SetFeedHub(nil)
	allocs := testing.AllocsPerRun(20, func() {
		if c := openFeedBlockCapture(10, 9, 8); c != nil {
			t.Fatal("expected nil capture when feed disabled")
		}
	})
	assert.Zero(t, allocs)

	hub, _ := installTestFeedHub(t)
	env := newLifecycleEnv(t)
	tx := signFixtureTx(t, nil, system.NewTransferInstruction(12_345, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())

	votes := false
	sub, err := hub.Subscribe(context.Background(), "frodo-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"tx": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	block := env.block([]*solana.Transaction{tx})
	block.MarkTransactionSignaturesVerified()
	exec := newBlockExecution(env.acctsDb, block, env.epochSchedule, 0, nil, &persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent)
	defer exec.close()
	require.NoError(t, exec.open())

	// Run LoadAndExecuteTransaction WITHOUT CapturePreBalances (simulating FRODO work-ahead).
	input := transactionExecutionInput(exec.slotCtx, tx, nil, nil, false, false)
	input.CapturePreBalances = false
	earlyOut := LoadAndExecuteTransaction(input)
	require.Nil(t, earlyOut.PreBalances)
	require.Nil(t, earlyOut.ProcessingResult.TransactionError)

	fc := openFeedBlockCapture(block.Slot, block.ParentSlot, 1)
	require.NotNil(t, fc)
	feeInfo, _, execErr := processTransactionWithResultAndFeed(exec.slotCtx, &exec.sigverifyWg, tx, nil, &DebugOptions{}, nil, false, &earlyOut, nil, nil, nil, fc.txSlot(0))
	require.NoError(t, execErr)
	require.NotNil(t, feeInfo)

	sealed := fc.seal(block, nil)
	hub.PublishBank(sealed)
	batch := drainBatches(t, sub.C(), 1)[0]
	require.Len(t, batch.Txs, 1)
	require.Len(t, batch.Txs[0].PreBalances, len(tx.Message.AccountKeys))
	assert.Equal(t, uint64(3_200_000), batch.Txs[0].PreBalances[0], "FRODO pre-balance must fall back to SlotCtx")
	assert.Equal(t, uint64(3_200_000-12_345-5_000), batch.Txs[0].PostBalances[0])
}

func TestFeedCapturePrivateReplayAndAdoptLocalLeader(t *testing.T) {
	hub, _ := installTestFeedHub(t)
	env := newLifecycleEnv(t)

	votes := false
	sub, err := hub.Subscribe(context.Background(), "leader-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{txfixture.DestPubkey()}},
		"t": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	// PrivateReplay must never capture feed events.
	privTx := signFixtureTx(t, nil, system.NewTransferInstruction(100, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	privBlock := env.block([]*solana.Transaction{privTx})
	privBlock.PrivateReplay = true
	privBlock.MarkTransactionSignaturesVerified()
	privSlotCtx, err := processBlock(env.acctsDb, privBlock, env.epochSchedule, 1, nil, &persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent, nil)
	require.NoError(t, err)
	assert.Nil(t, feedCaptures.take(privSlotCtx))

	// Local leader adopt path captures producer writes into feedCaptures.
	leaderBlock := env.block([]*solana.Transaction{privTx})
	leaderBlock.Transactions[0].Message.RecentBlockhash = txfixture.TestBlockhash()
	exec := newBlockExecution(env.acctsDb, leaderBlock, env.epochSchedule, 0, nil, &persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent)
	defer exec.close()
	require.NoError(t, exec.open())
	slotCtx := exec.slotCtx
	OpenProducerFeedCapture(slotCtx, leaderBlock.ParentSlot)

	input := transactionExecutionInput(slotCtx, privTx, nil, nil, false, false)
	out := LoadAndExecuteTransaction(input)
	require.Nil(t, out.ProcessingResult.TransactionError)
	require.NoError(t, ApplySuccessfulTransactionWithFeed(slotCtx, 0, privTx, out))

	slotCtx.FinalBankhash = bytes.Repeat([]byte{0x42}, 32)
	leaderBlock.HasAlpenglowBlockID = true
	leaderBlock.AlpenglowBlockID = [32]byte{0x77}
	RegisterLocalLeaderBlockCommit(slotCtx, leaderBlock)

	adopted, err := adoptLocalLeaderBlock(leaderBlock, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), &persistedTracker{})
	require.NoError(t, err)
	fc := feedCaptures.take(adopted)
	require.NotNil(t, fc)
	hub.PublishBank(fc.seal(leaderBlock, nil))

	got := drainBatches(t, sub.C(), 1)[0]
	require.Len(t, got.Txs, 1)
	require.Len(t, got.Accounts, 1)
	assert.Equal(t, txfixture.DestPubkey(), got.Accounts[0].Pubkey)
	assert.Equal(t, uint64(10_000_100), got.Accounts[0].Lamports)
}

type testBankViewAccts struct{}

func (a *testBankViewAccts) Generation() uint64 { return 2 }
func (a *testBankViewAccts) LookupAt([32]byte, uint64) (*accounts.Account, bool) {
	return nil, false
}
func (a *testBankViewAccts) ReadPublication() (uint64, uint64, bool) { return 1, 0, true }
func (a *testBankViewAccts) GetDurable(solana.PublicKey) (*accounts.Account, error) {
	return nil, nil
}
func (a *testBankViewAccts) GetDurableBatch(_ context.Context, pks []solana.PublicKey, _ uint64) ([]*accounts.Account, error) {
	return make([]*accounts.Account, len(pks)), nil
}

func TestFeedCaptureFullTxMetadata(t *testing.T) {
	runCase := func(fullMeta bool) []feed.TxEvent {
		cfg := feed.DefaultConfig()
		cfg.AllowAllTransactions = true
		cfg.FullTxMetadata = fullMeta
		cfg.ResumeSlots = 32
		hub, _ := installTestFeedHubWithCfg(t, cfg)

		votes := false
		sub, err := hub.Subscribe(context.Background(), "step8", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
			"txs": {AllTransactions: true, Votes: &votes},
		})
		require.NoError(t, err)
		defer sub.Close()

		ctx, cpiTx, _ := transactionMetadataCPIFixture(t, true)
		memoProg := solana.PublicKey{0x92}
		require.NoError(t, ctx.SetAccount(memoProg, &accounts.Account{
			Key:        memoProg,
			Owner:      addresses.BpfLoader2Addr,
			Lamports:   100_000_000,
			Data:       fixtures.Load(t, "sealevel", "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr.so"),
			Executable: true,
			RentEpoch:  ^uint64(0),
		}))
		require.NoError(t, ctx.SetAccount(solana.TokenProgramID, &accounts.Account{
			Key:        solana.TokenProgramID,
			Owner:      addresses.BpfLoader2Addr,
			Lamports:   100_000_000,
			Data:       fixtures.Load(t, "sbpf", "spl-token.so"),
			Executable: true,
			RentEpoch:  ^uint64(0),
		}))

		mint, source, destination := solana.PublicKey{0x51}, solana.PublicKey{0x53}, solana.PublicKey{0x54}
		payer := txfixture.PayerPubkey()
		tokenData := func(amount uint64) []byte {
			data := make([]byte, 165)
			copy(data, mint[:])
			copy(data[32:], payer[:])
			binary.LittleEndian.PutUint64(data[64:], amount)
			data[108] = 1
			return data
		}
		require.NoError(t, ctx.SetAccount(source, &accounts.Account{
			Key: source, Owner: solana.TokenProgramID, Lamports: 100_000_000, Data: tokenData(1_000_000), RentEpoch: ^uint64(0),
		}))
		require.NoError(t, ctx.SetAccount(destination, &accounts.Account{
			Key: destination, Owner: solana.TokenProgramID, Lamports: 100_000_000, Data: tokenData(5), RentEpoch: ^uint64(0),
		}))
		mintData := make([]byte, 82)
		binary.LittleEndian.PutUint64(mintData[36:], 1_000_005)
		mintData[44], mintData[45] = 6, 1
		require.NoError(t, ctx.SetAccount(mint, &accounts.Account{
			Key: mint, Owner: solana.TokenProgramID, Lamports: 100_000_000, Data: mintData, RentEpoch: ^uint64(0),
		}))

		combinedTx := signLifecycleInstructions(t,
			token.NewTransferCheckedInstruction(1000, 6, source, mint, destination, payer, nil).Build(),
			solana.NewInstruction(memoProg, solana.AccountMetaSlice{solana.Meta(payer).SIGNER()}, []byte("hello step8")),
		)
		blk := &b.Block{
			Slot:                ctx.Slot,
			ParentSlot:          ctx.Slot - 1,
			Blockhash:           [32]byte{0x21},
			LastBlockhash:       [32]byte{0x20},
			BankHash:            [32]byte{0x22},
			UnixTimestamp:       1700000000,
			BlockHeight:         1,
			Transactions:        []*solana.Transaction{combinedTx, cpiTx},
			HasAlpenglowBlockID: true,
			AlpenglowBlockID:    [32]byte{0x23},
			PrivateNoBankhash:   true,
		}
		blk.MarkTransactionSignaturesVerified()

		exec := newBlockExecution(ctx.AccountsDb, blk, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000}, 1, nil, nil, nil, nil, false, nil)
		exec.slotCtx = ctx
		exec.feedCapture = openFeedBlockCapture(blk.Slot, blk.ParentSlot, len(blk.Transactions))
		feeInfos, cus, err := exec.runTransactionGroup(blk.Transactions, []bool{true, true}, false, 0)
		require.NoError(t, err)
		require.NotNil(t, feeInfos)
		require.NotNil(t, cus)
		fc := exec.feedCapture
		require.NotNil(t, fc)
		cb := fc.seal(blk, nil)
		hub.PublishBank(cb)

		batch := drainBatches(t, sub.C(), 1)[0]
		require.Len(t, batch.Txs, 2)
		return batch.Txs
	}

	_ = solana.PublicKey{}
	leanTxs := runCase(false)
	leanEv := leanTxs[0]
	assert.False(t, leanEv.HasFullMetadata)
	assert.Empty(t, leanEv.LogMessages)
	assert.Empty(t, leanEv.InnerInstructions)
	assert.Empty(t, leanEv.PreTokenBalances)
	assert.Empty(t, leanEv.PostTokenBalances)
	assert.Nil(t, leanEv.ReturnData)

	fullTxs := runCase(true)
	fullEv := fullTxs[0]
	assert.True(t, fullEv.HasFullMetadata)
	assert.Nil(t, fullEv.Err)
	assert.Contains(t, fullEv.LogMessages, "Program log: Memo (len 11): \"hello step8\"")
	require.Len(t, fullEv.PreTokenBalances, 2)
	require.Len(t, fullEv.PostTokenBalances, 2)
	assert.Equal(t, uint8(6), fullEv.PreTokenBalances[0].Decimals)
	assert.Equal(t, uint64(1_000_000), fullEv.PreTokenBalances[0].Amount)
	assert.Equal(t, uint64(999_000), fullEv.PostTokenBalances[0].Amount)
	assert.Equal(t, uint64(5), fullEv.PreTokenBalances[1].Amount)
	assert.Equal(t, uint64(1_005), fullEv.PostTokenBalances[1].Amount)

	cpiEv := fullTxs[1]
	assert.True(t, cpiEv.HasFullMetadata)
	assert.Nil(t, cpiEv.Err)
	require.Len(t, cpiEv.InnerInstructions, 1)
	require.Len(t, cpiEv.InnerInstructions[0].Instructions, 1)
	assert.Equal(t, uint32(2), cpiEv.InnerInstructions[0].Instructions[0].StackHeight)
}

func TestFeedCaptureStreamingIntraSlotAndDiscard(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.StreamIntraSlot = true
	cfg.FullTxMetadata = false
	cfg.ResumeSlots = 32
	hub, _ := installTestFeedHubWithCfg(t, cfg)
	env := newLifecycleEnv(t)

	votes := false
	sub, err := hub.Subscribe(context.Background(), "stream-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {Accounts: []solana.PublicKey{txfixture.DestPubkey()}, Slots: true},
		"t": {AllTransactions: true, Votes: &votes},
	})
	require.NoError(t, err)
	defer sub.Close()

	tx1 := signFixtureTx(t, nil, system.NewTransferInstruction(111, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	tx2 := signFixtureTx(t, nil, system.NewTransferInstruction(222, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	blk := env.block([]*solana.Transaction{tx1, tx2})
	blk.MarkTransactionSignaturesVerified()

	// Attempt 1 (streaming): group 0 flushes tx1+account BEFORE bank seals, then discards.
	exec1 := newBlockExecution(env.acctsDb, blk, env.epochSchedule, 1, nil, &persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent)
	require.NoError(t, exec1.open())
	exec1.feedCapture = openFeedBlockCapture(blk.Slot, blk.ParentSlot, 0)
	exec1.feedCapture.beginStreaming()
	_, _, err = exec1.runTransactionGroup(blk.Transactions[:1], []bool{true}, false, 0)
	require.NoError(t, err)
	exec1.feedCapture.flushStreamingDelta()

	bOpen := drainBatches(t, sub.C(), 1)[0]
	assert.Equal(t, feed.SlotCreated, bOpen.Slot.Status)
	bDelta := drainBatches(t, sub.C(), 1)[0]
	assert.True(t, bDelta.Streaming)
	require.Len(t, bDelta.Txs, 1)
	assert.Equal(t, tx1.Signatures[0], bDelta.Txs[0].Signature)
	require.Len(t, bDelta.Accounts, 1)
	assert.Equal(t, uint64(10_000_111), bDelta.Accounts[0].Lamports)

	exec1.feedCapture.discardStreaming("streaming discard: prefix_mismatch")
	exec1.feedCapture = nil
	exec1.close()
	bDead := drainBatches(t, sub.C(), 1)[0]
	assert.Equal(t, feed.SlotDead, bDead.Slot.Status)
	assert.Contains(t, bDead.Slot.DeadReason, "prefix_mismatch")

	// Attempt 2 (fresh block Gen): group 0 streams tx1, group 1 streams in finalize -> zero duplicate tx1.
	blk2 := env.block([]*solana.Transaction{tx1, tx2})
	blk2.MarkTransactionSignaturesVerified()
	exec2 := newBlockExecution(env.acctsDb, blk2, env.epochSchedule, 1, nil, &persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent)
	defer exec2.close()
	require.NoError(t, exec2.open())
	exec2.feedCapture = openFeedBlockCapture(blk2.Slot, blk2.ParentSlot, 0)
	exec2.feedCapture.beginStreaming()
	_, _, err = exec2.runTransactionGroup(blk2.Transactions[:1], []bool{true}, false, 0)
	require.NoError(t, err)
	exec2.feedCapture.flushStreamingDelta()
	_, _, err = exec2.runTransactionGroup(blk2.Transactions[1:], []bool{true}, false, 1)
	require.NoError(t, err)
	hub.PublishBank(exec2.feedCapture.seal(blk2, nil))

	got2 := drainBatches(t, sub.C(), 3)
	assert.Equal(t, feed.SlotCreated, got2[0].Slot.Status)
	assert.True(t, got2[1].Streaming)
	require.Len(t, got2[1].Txs, 1)
	assert.Equal(t, tx1.Signatures[0], got2[1].Txs[0].Signature)
	assert.Equal(t, feed.SlotProcessed, got2[2].Slot.Status)
	require.Len(t, got2[2].Txs, 1)
	assert.Equal(t, tx2.Signatures[0], got2[2].Txs[0].Signature)
}

func TestFeedCaptureSlotsMetaOnlySkipsTxSlots(t *testing.T) {
	union, err := feed.CompilePartsUnion(map[string]feed.Filter{
		"slots": {Slots: true},
		"meta":  {BlockMeta: true},
	}, 1000)
	require.NoError(t, err)
	hub := feed.NewHub(feed.DefaultConfig())
	defer hub.Close()

	fc := openFeedBlockCaptureWithHub(hub, union, 999, 998, 2500, false)
	require.NotNil(t, fc)
	assert.Empty(t, fc.txSlots, "slots/meta-only capture must not allocate txSlots")
	fc.ensureTxSlots(5000)
	assert.Empty(t, fc.txSlots)
}

func TestFeedCaptureEpochBoundaryRewardBurstAndOverflowGap(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.ResumeSlots = 16
	cfg.MaxBankCaptureMB = 2
	hub, _ := installTestFeedHubWithCfg(t, cfg)

	sub, err := hub.Subscribe(context.Background(), "stake-sub", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"stake": {Owners: []solana.PublicKey{addresses.StakeProgramAddr}},
	})
	require.NoError(t, err)
	defer sub.Close()

	require.Eventually(t, func() bool { return hub.UnionFilter() != nil }, time.Second, 5*time.Millisecond)

	// 1. 2,000-account Stake partitioned reward bank-end burst (TxIndex = -1) fits inside 2 MiB budget.
	const rewardCount = 2_000
	stakeAccts := make([]*accounts.Account, rewardCount)
	for i := 0; i < rewardCount; i++ {
		var pk solana.PublicKey
		binary.LittleEndian.PutUint64(pk[:8], uint64(i+1))
		stakeAccts[i] = &accounts.Account{
			Key:       pk,
			Lamports:  1_000_000 + uint64(i),
			Owner:     addresses.StakeProgramAddr,
			RentEpoch: 100,
			Data:      make([]byte, 200),
		}
	}
	fc := openFeedBlockCapture(900, 899, 0)
	require.NotNil(t, fc)
	fc.recordBankEndAccounts(stakeAccts)
	sealed := fc.seal(&b.Block{Slot: 900, ParentSlot: 899}, nil)
	require.NotNil(t, sealed)
	assert.False(t, sealed.Incomplete)
	require.Len(t, sealed.Accounts, rewardCount)
	for i := 1; i < len(sealed.Accounts); i++ {
		assert.Greater(t, sealed.Accounts[i].WriteVersion, sealed.Accounts[i-1].WriteVersion)
		assert.Equal(t, int32(-1), sealed.Accounts[i].TxIndex)
	}
	hub.PublishBank(sealed)
	bOk := drainBatches(t, sub.C(), 1)[0]
	require.Len(t, bOk.Accounts, rewardCount)

	// 2. Oversized bank-end burst exceeding MaxBankCaptureMB=2 sets Incomplete -> ErrGap with last slot 900.
	bigData := make([]byte, 4096)
	bigBurst := make([]*accounts.Account, 600)
	for i := range bigBurst {
		var pk solana.PublicKey
		binary.LittleEndian.PutUint64(pk[:8], uint64(50_000+i))
		bigBurst[i] = &accounts.Account{
			Key:      pk,
			Lamports: 500,
			Owner:    addresses.StakeProgramAddr,
			Data:     bigData,
		}
	}
	fcOver := openFeedBlockCapture(901, 900, 0)
	require.NotNil(t, fcOver)
	fcOver.recordBankEndAccounts(bigBurst)
	sealedOver := fcOver.seal(&b.Block{Slot: 901, ParentSlot: 900}, nil)
	require.NotNil(t, sealedOver)
	assert.True(t, sealedOver.Incomplete)
	hub.PublishBank(sealedOver)

	for range sub.C() {
	}
	require.ErrorIs(t, sub.Err(), feed.ErrGap)
	assert.Contains(t, sub.Err().Error(), "900")
}

type mockUnrootedReader struct {
	accts map[solana.PublicKey]*accounts.Account
}

func (m *mockUnrootedReader) GetAccount(_ uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if a, ok := m.accts[pubkey]; ok {
		return a, nil
	}
	return nil, accounts.ErrAccountNotFound
}

func TestFeedCaptureEdgeCases(t *testing.T) {
	// 1. Zero-lamport closed account is sanitized to canonical tombstone before MatchAccount/clone.
	kTomb := solana.PublicKey{0xA1}
	oldOwner := solana.PublicKey{0xB2}
	uOwner, err := feed.CompilePartsUnion(map[string]feed.Filter{
		"by_owner": {Owners: []solana.PublicKey{oldOwner}},
	}, 100)
	require.NoError(t, err)
	fcOwner := openFeedBlockCaptureWithHub(feed.NewHub(feed.DefaultConfig()), uOwner, 50, 49, 1, false)
	defer fcOwner.hub.Close()

	txAccts := &sealevel.TransactionAccounts{
		Accounts: []*accounts.Account{{
			Key:        kTomb,
			Lamports:   0,
			Owner:      oldOwner,
			Executable: true,
			RentEpoch:  7,
			Data:       []byte{1, 2, 3},
		}},
		Touched: []bool{true},
	}
	fcOwner.txSlot(0).recordSuccessCommit(txAccts, nil, nil, 0)
	assert.Empty(t, fcOwner.txSlot(0).accounts, "closed 0-lamport account must not match old Owner")

	uKey, err := feed.CompilePartsUnion(map[string]feed.Filter{
		"by_key": {Accounts: []solana.PublicKey{kTomb}},
	}, 100)
	require.NoError(t, err)
	fcKey := openFeedBlockCaptureWithHub(feed.NewHub(feed.DefaultConfig()), uKey, 50, 49, 1, false)
	defer fcKey.hub.Close()
	fcKey.txSlot(0).recordSuccessCommit(txAccts, nil, nil, 0)
	require.Len(t, fcKey.txSlot(0).accounts, 1)
	ev := fcKey.txSlot(0).accounts[0]
	assert.Zero(t, ev.Lamports)
	assert.Equal(t, solana.PublicKey{}, ev.Owner)
	assert.False(t, ev.Executable)
	assert.Nil(t, ev.Data)
	assert.Equal(t, uint64(math.MaxUint64), ev.RentEpoch)
	sealedTomb := fcKey.seal(&b.Block{Slot: 50, ParentSlot: 49}, nil)
	require.Len(t, sealedTomb.Accounts, 1)
	assert.GreaterOrEqual(t, sealedTomb.Accounts[0].WriteVersion, uint64(1)<<62)

	// 2. readBalancesFromSlotCtx falls back to BankSysvars and UnrootedRead without triggering ParentReadHook.
	kLocal := solana.PublicKey{0xC1}
	kSys := sealevel.SysvarRentAddr
	kUnrooted := solana.PublicKey{0xC2}
	parentHookCalls := 0
	snapAccts := accounts.NewMemAccounts()
	require.NoError(t, snapAccts.SetAccount((*[32]byte)(&kLocal), &accounts.Account{Key: kLocal, Lamports: 111}))
	sysvars, err := sealevel.NewBankSysvars(50, &accounts.Account{Key: kSys, Lamports: 222, Data: make([]byte, 17)})
	require.NoError(t, err)
	slotCtx := &sealevel.SlotCtx{
		Slot:     50,
		Accounts: snapAccts,
		UnrootedRead: &mockUnrootedReader{accts: map[solana.PublicKey]*accounts.Account{
			kUnrooted: {Key: kUnrooted, Lamports: 333},
		}},
		ParentReadHook: func(solana.PublicKey) { parentHookCalls++ },
	}
	require.NoError(t, slotCtx.PublishBankSysvars(sysvars))
	bals := readBalancesFromSlotCtx(slotCtx, []solana.PublicKey{kLocal, kSys, kUnrooted, {0xFF}})
	assert.Equal(t, []uint64{111, 222, 333, 0}, bals)
	assert.Zero(t, parentHookCalls)

	// 3. feedTxSlot.begin resets prior per-tx fields cleanly when slot is reused.
	tx := &solana.Transaction{
		Signatures: []solana.Signature{{0x77}},
		Message:    solana.Message{AccountKeys: []solana.PublicKey{kTomb}},
	}
	sl := &feedTxSlot{
		parent:            fcKey,
		txIndex:           0,
		matchedTx:         true,
		preBalances:       []uint64{99},
		postBalances:      []uint64{88},
		errBytes:          []byte{1, 2},
		txRecorded:        true,
		accounts:          []feed.AccountEvent{ev},
		metaEnabled:       true,
		hasFullMeta:       true,
		logs:              []string{"stale"},
		returnData:        &feed.ReturnData{Data: []byte{9}},
		preTokenBalances:  []feed.TokenBalance{{AccountIndex: 0}},
		postTokenBalances: []feed.TokenBalance{{AccountIndex: 0}},
	}
	require.False(t, sl.begin(tx))
	assert.False(t, sl.matchedTx)
	assert.Nil(t, sl.preBalances)
	assert.Nil(t, sl.postBalances)
	assert.Nil(t, sl.errBytes)
	assert.False(t, sl.txRecorded)
	assert.Nil(t, sl.accounts)
	assert.True(t, sl.metaEnabled, "beginMetadataGroup pre-mark must be preserved")
	assert.False(t, sl.hasFullMeta)
	assert.Nil(t, sl.logs)
	assert.Nil(t, sl.returnData)
	assert.Nil(t, sl.preTokenBalances)
	assert.Nil(t, sl.postTokenBalances)

	// 4. buildFeedBlockMeta uses Alpenglow FooterProducerTimeNanos and SysvarClock fallback when UnixTimestamp==0.
	mFooter := buildFeedBlockMeta(feed.BankID{Slot: 50, Gen: 1}, &b.Block{
		Slot:                    50,
		ParentSlot:              49,
		FooterProducerTimeNanos: 1_750_000_000_000_000_000,
	}, 0, 17)
	assert.Equal(t, int64(1_750_000_000), mFooter.BlockTime)
	assert.Equal(t, uint64(17), mFooter.UpdatedAccountCount)

	clkSys, err := sealevel.NewBankSysvars(50, &accounts.Account{
		Key:      sealevel.SysvarClockAddr,
		Lamports: 1,
		Data:     (&sealevel.SysvarClock{Slot: 50, UnixTimestamp: 1_760_000_123}).MustMarshal(),
	})
	require.NoError(t, err)
	require.NoError(t, slotCtx.PublishBankSysvars(clkSys))
	fcClock := openFeedBlockCaptureWithHub(fcKey.hub, uKey, 50, 49, 0, false)
	fcClock.captureClockTime(slotCtx)
	assert.Equal(t, int64(1_760_000_123), fcClock.clockTime)
	mClock := buildFeedBlockMeta(feed.BankID{Slot: 50, Gen: 1}, &b.Block{Slot: 50, ParentSlot: 49}, fcClock.clockTime, 0)
	assert.Equal(t, int64(1_760_000_123), mClock.BlockTime)
}

func TestFeedCaptureWorkAheadAdoptedFullMetaParity(t *testing.T) {
	tx, err := solana.TransactionFromBytes(txfixture.MustSignedTransferWire(0))
	require.NoError(t, err)

	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		FullTxMetadata:       true,
		ResumeSlots:          8,
		MaxSubscribers:       4,
		SubscriberQueueMB:    8,
		MaxBankCaptureMB:     8,
	})
	defer hub.Close()
	sub, err := hub.Subscribe(t.Context(), "frodo-meta", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"txs": {AllTransactions: true},
	})
	require.NoError(t, err)
	defer sub.Close()
	require.Eventually(t, func() bool {
		u := hub.UnionFilter()
		return u != nil && u.HasTxInterest()
	}, 2*time.Second, time.Millisecond)

	runOnce := func(useSpeculativeAdopted bool) feed.TxEvent {
		slotCtx, cleanup := newCommitTestSlotCtx()
		defer cleanup()
		overlay := accounts.NewOverlayAccounts(slotCtx.Accounts)
		slotCtx.Accounts = overlay

		fc := openFeedBlockCaptureWithHub(hub, hub.UnionFilter(), 120, 119, 1, true)
		require.NotNil(t, fc)
		group := fc.beginMetadataGroup(slotCtx, []*solana.Transaction{tx}, 0)
		require.NotNil(t, group)

		var executed *LoadAndExecuteTransactionOutput
		if useSpeculativeAdopted {
			sealed := sealevel.NewSealedSlotCtx(slotCtx, accounts.NewRecordingReader(overlay))
			specIn := transactionExecutionInput(sealed, tx, nil, nil, false, false)
			specIn.Speculative = true
			specIn.CapturePreBalances = true
			specIn.RecordLogs = true
			specIn.boundedMetadata = true
			specIn.RecordInnerInstructions = true
			out := LoadAndExecuteTransaction(specIn)
			require.True(t, out.CapturedFullMeta)
			out.ExecCtx.SlotCtx = slotCtx
			executed = &out
		}

		var sigWg sync.WaitGroup
		feeInfo, cu, err := processTransactionWithResultAndFeed(slotCtx, &sigWg, tx, nil, nil, nil, false, executed, nil, nil, nil, fc.txSlot(0))
		require.NoError(t, err)
		require.NotNil(t, feeInfo)
		require.NotZero(t, cu)
		fc.finishMetadataGroup(group, 0, 1)
		sealed := fc.seal(&b.Block{Slot: 120, ParentSlot: 119, Transactions: []*solana.Transaction{tx}}, nil)
		require.Len(t, sealed.Txs, 1)
		return sealed.Txs[0]
	}

	evDirect := runOnce(false)
	evFRODO := runOnce(true)
	assert.Equal(t, evDirect.Signature, evFRODO.Signature)
	assert.Equal(t, evDirect.Fee, evFRODO.Fee)
	assert.Equal(t, evDirect.ComputeUnits, evFRODO.ComputeUnits)
	assert.Equal(t, evDirect.PreBalances, evFRODO.PreBalances)
	assert.Equal(t, evDirect.PostBalances, evFRODO.PostBalances)
	assert.Equal(t, evDirect.HasFullMetadata, evFRODO.HasFullMetadata)
	assert.True(t, evFRODO.HasFullMetadata)
	assert.Equal(t, evDirect.LogMessages, evFRODO.LogMessages)
	assert.Equal(t, evDirect.InnerInstructions, evFRODO.InnerInstructions)
	assert.Equal(t, evDirect.PreTokenBalances, evFRODO.PreTokenBalances)
	assert.Equal(t, evDirect.PostTokenBalances, evFRODO.PostTokenBalances)
	assert.Equal(t, evDirect.ReturnData, evFRODO.ReturnData)
}

func TestFeedCaptureParallelTxLoopWithFRODOAndFullMeta(t *testing.T) {
	savedEnabled := workAheadEnabled
	workAheadEnabled = true
	t.Cleanup(func() { workAheadEnabled = savedEnabled })

	pool := workAheadArenas
	workAheadArenas = make(chan *arena.Arena[sealevel.BorrowedAccount], 4)
	for range 4 {
		workAheadArenas <- arena.New[sealevel.BorrowedAccount](64)
	}
	t.Cleanup(func() { workAheadArenas = pool })

	payer := txfixture.PayerPubkey()
	dest := txfixture.DestPubkey()
	txFail, err := solana.NewTransaction(
		[]solana.Instruction{system.NewTransferInstruction(100_000_000_000, payer, dest).Build()},
		txfixture.TestBlockhash(),
		solana.TransactionPayer(payer),
	)
	require.NoError(t, err)
	key := txfixture.PayerPrivateKey()
	_, err = txFail.Sign(func(solana.PublicKey) *solana.PrivateKey { return &key })
	require.NoError(t, err)

	txSucc, err := solana.TransactionFromBytes(txfixture.MustSignedTransferWire(0))
	require.NoError(t, err)

	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		FullTxMetadata:       true,
		ResumeSlots:          8,
		MaxSubscribers:       4,
		SubscriberQueueMB:    8,
		MaxBankCaptureMB:     8,
	})
	t.Cleanup(hub.Close)
	sub, err := hub.Subscribe(t.Context(), "frodo-parallel", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"txs": {AllTransactions: true},
	})
	require.NoError(t, err)
	t.Cleanup(sub.Close)
	require.Eventually(t, func() bool {
		u := hub.UnionFilter()
		return u != nil && u.HasTxInterest()
	}, 2*time.Second, time.Millisecond)

	runLoop := func(slot uint64, parallelism int) *feed.CapturedBank {
		slotCtx, cleanup := newCommitTestSlotCtx()
		t.Cleanup(cleanup)
		slotCtx.Slot = slot
		slotCtx.Accounts = accounts.NewOverlayAccounts(slotCtx.Accounts)
		t.Cleanup(func() { clearWorkAheadRan(slot) })

		txs := []*solana.Transaction{txFail, txSucc}
		block := &b.Block{
			Slot:         slot,
			ParentSlot:   slot - 1,
			Transactions: txs,
		}
		fc := openFeedBlockCaptureWithHub(hub, hub.UnionFilter(), slot, slot-1, len(txs), true)
		require.NotNil(t, fc)
		group := fc.beginMetadataGroup(slotCtx, txs, 0)
		require.NotNil(t, group)
		require.True(t, fc.capturesEveryFullMeta())

		execPlan := blockTransactionExecutionPlan{
			execute: []bool{true, true},
		}
		txCUs := make([]uint64, len(txs))
		var wg sync.WaitGroup
		var feeAcc fees.TxFeeInfoAccumulator
		var loopErr error
		if parallelism > 0 {
			planner := newPreparedDependencyPlanner()
			require.True(t, planner.tryStart(block))
			feeAcc, _, loopErr = parallelTxLoop(slotCtx, &wg, planner, block, execPlan, txCUs, parallelism, nil, false, nil, nil, fc)
		} else {
			feeAcc, _, loopErr = sequentialTxLoop(slotCtx, &wg, block, execPlan, txCUs, nil, false, nil, nil, fc)
		}
		require.NoError(t, loopErr)
		_ = feeAcc
		fc.finishMetadataGroup(group, 0, len(txs))
		return fc.seal(block, nil)
	}

	seqSealed := runLoop(130, 0)
	parSealed := runLoop(131, 2)
	require.Len(t, seqSealed.Txs, 2)
	require.Len(t, parSealed.Txs, 2)
	for i := range 2 {
		assert.Equal(t, seqSealed.Txs[i].Signature, parSealed.Txs[i].Signature)
		assert.Equal(t, seqSealed.Txs[i].Err, parSealed.Txs[i].Err)
		assert.Equal(t, seqSealed.Txs[i].Fee, parSealed.Txs[i].Fee)
		assert.Equal(t, seqSealed.Txs[i].ComputeUnits, parSealed.Txs[i].ComputeUnits)
		assert.Equal(t, seqSealed.Txs[i].PreBalances, parSealed.Txs[i].PreBalances)
		assert.Equal(t, seqSealed.Txs[i].PostBalances, parSealed.Txs[i].PostBalances)
		assert.True(t, parSealed.Txs[i].HasFullMetadata)
		assert.Equal(t, seqSealed.Txs[i].LogMessages, parSealed.Txs[i].LogMessages)
		assert.Equal(t, seqSealed.Txs[i].InnerInstructions, parSealed.Txs[i].InnerInstructions)
		assert.Equal(t, seqSealed.Txs[i].PreTokenBalances, parSealed.Txs[i].PreTokenBalances)
		assert.Equal(t, seqSealed.Txs[i].PostTokenBalances, parSealed.Txs[i].PostTokenBalances)
		assert.Equal(t, seqSealed.Txs[i].ReturnData, parSealed.Txs[i].ReturnData)
	}
}

func TestFeedGlobalMintCacheIsolationAndPreSealUpdatedAccountCount(t *testing.T) {
	// Seed globalSPLTokenMintCache with a synthetic future mint.
	mintKey := solana.NewWallet().PublicKey()
	gslot := mintCacheSlot(mintKey, uint64(len(globalSPLTokenMintCache)-1))
	prevEntry := globalSPLTokenMintCache[gslot].Swap(&cachedFeedMint{
		key: mintKey,
		state: tokenMintState{
			ProgramID: solana.TokenProgramID,
			Decimals:  9,
			Valid:     true,
		},
	})
	defer globalSPLTokenMintCache[gslot].Store(prevEntry)

	// 1. In-tx uninitialized mint (inlineMints) MUST override globalSPLTokenMintCache.
	uninitData := make([]byte, 82)
	uninitData[44] = 6
	uninitData[45] = 0 // is_initialized = false
	ov := accounts.NewMemAccounts()
	pkArr := [32]byte(mintKey)
	require.NoError(t, ov.SetAccount(&pkArr, &accounts.Account{
		Key:      mintKey,
		Owner:    solana.TokenProgramID,
		Lamports: 1000,
		Data:     uninitData,
	}))
	slotCtx := &sealevel.SlotCtx{Slot: 10, Accounts: ov}
	var blockCache blockTokenMintCache
	var txMemo []feedInlineMint
	inlineMints := []feedInlineMint{{key: mintKey, state: decodeTokenMint(&accounts.Account{
		Key:      mintKey,
		Owner:    solana.TokenProgramID,
		Lamports: 1000,
		Data:     uninitData,
	})}}

	got, txMemo, err := resolveSingleFeedMint(mintKey, solana.TokenProgramID, inlineMints, txMemo, slotCtx, &blockCache, true)
	require.NoError(t, err)
	require.False(t, got.Valid, "in-tx uninitialized mint must shadow globalSPLTokenMintCache")

	// 2. When allowGlobalCache == false (historyMode / PrivateReplay / DeferVoteCachePublication),
	// an absent mint must NOT hit globalSPLTokenMintCache.
	ovEmpty := accounts.NewMemAccounts()
	emptyCtx := &sealevel.SlotCtx{
		Slot:     10,
		Accounts: ovEmpty,
		UnrootedRead: &funcBoundedReader{fn: func(slot uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error) {
			return nil, accounts.ErrAccountNotFound
		}},
	}
	txMemo = nil
	var blockCache2 blockTokenMintCache
	// Missing mint via unrooted reader returns error (or nil if ErrNoAccount); verify it never returns decimals=9!
	gotHist, _, _ := resolveSingleFeedMint(mintKey, solana.TokenProgramID, nil, txMemo, emptyCtx, &blockCache2, false)
	require.False(t, gotHist.Valid, "history/private replay must never consult globalSPLTokenMintCache")

	// 3. preSealOwned records totalModifiedAccounts into BlockMeta.UpdatedAccountCount
	// even when subscriber filter only requests BlockMeta (no AccountInterest).
	hub := feed.NewHub(feed.Config{ResumeSlots: 8, MaxSubscribers: 4, SubscriberQueueMB: 4, MaxBankCaptureMB: 4})
	defer hub.Close()
	_, err = hub.Subscribe(t.Context(), "meta-only", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"bm": {BlockMeta: true},
	})
	require.NoError(t, err)
	fc := openFeedBlockCaptureWithHub(hub, hub.UnionFilter(), 42, 41, 0, false)
	require.NotNil(t, fc)
	mod := []*accounts.Account{
		{Key: solana.PublicKey{1}, Lamports: 10},
		{Key: solana.PublicKey{2}, Lamports: 20},
		{Key: solana.PublicKey{3}, Lamports: 30},
	}
	blk := &b.Block{Slot: 42, ParentSlot: 41}
	fc.preSealOwned(blk, mod)
	sealed := fc.seal(blk, nil)
	require.NotNil(t, sealed)
	require.NotNil(t, sealed.Meta)
	require.Equal(t, uint64(3), sealed.Meta.UpdatedAccountCount)
}

type funcBoundedReader struct {
	fn func(slot uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error)
}

func (f *funcBoundedReader) GetAccount(slot uint64, key solana.PublicKey) (*accounts.Account, error) {
	return f.fn(slot, key, metadataAccountDataLimit)
}

func (f *funcBoundedReader) GetAccountWithDataLimit(slot uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error) {
	return f.fn(slot, key, limit)
}

func TestFeedDeferredArenaDetachmentZeroLeak(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllAccounts = true
	hub := feed.NewHub(cfg)
	defer hub.Close()

	_, err := hub.Subscribe(t.Context(), "all", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"a": {AllAccounts: true},
	})
	require.NoError(t, err)

	pa := arena.New[byte](4096)
	fc := openFeedBlockCaptureWithHub(hub, hub.UnionFilter(), 500, 499, 2, false)
	require.NotNil(t, fc)
	fc.paramArena = pa

	// Allocate two writes for keyA (intermediate + final) and one write for keyB inside pa.
	var keyA, keyB solana.PublicKey
	keyA[0] = 0x11
	keyB[0] = 0x22

	a1, ok1 := pa.AllocN(64)
	require.True(t, ok1)
	for i := range a1 {
		a1[i] = 0xAA
	}
	a2, ok2 := pa.AllocN(64)
	require.True(t, ok2)
	for i := range a2 {
		a2[i] = 0xBB
	}
	b1, ok3 := pa.AllocN(64)
	require.True(t, ok3)
	for i := range b1 {
		b1[i] = 0xCC
	}

	evA1, _ := fc.captureAccountEventSlab(&accounts.Account{Key: keyA, Lamports: 10, Data: a1}, 0, 0, solana.Signature{1}, false, fc.txSlot(0))
	fc.txSlot(0).accounts = append(fc.txSlot(0).accounts, evA1)
	evA2, _ := fc.captureAccountEventSlab(&accounts.Account{Key: keyA, Lamports: 20, Data: a2}, 0, 1, solana.Signature{2}, false, fc.txSlot(1))
	fc.txSlot(1).accounts = append(fc.txSlot(1).accounts, evA2)
	evB1, _ := fc.captureAccountEventSlab(&accounts.Account{Key: keyB, Lamports: 30, Data: b1}, 0, 1, solana.Signature{2}, false, fc.txSlot(1))
	fc.txSlot(1).accounts = append(fc.txSlot(1).accounts, evB1)

	// Final bank-end detached accounts (like compileAccountsWithPrehash output).
	detachedA2 := bytes.Repeat([]byte{0xBB}, 64)
	detachedB1 := bytes.Repeat([]byte{0xCC}, 64)
	mod := []*accounts.Account{
		{Key: keyA, Lamports: 20, Data: detachedA2},
		{Key: keyB, Lamports: 30, Data: detachedB1},
	}

	blk := &b.Block{Slot: 500, ParentSlot: 499}
	fc.preSealOwned(blk, mod)
	sealed := fc.seal(blk, nil)
	require.NotNil(t, sealed)
	require.Len(t, sealed.Accounts, 3)

	// Poison & reset the parameter arena completely to prove zero slices alias pa.
	for i := range a1 {
		a1[i] = 0x00
		a2[i] = 0x00
		b1[i] = 0x00
	}
	pa.Reset()

	// All 3 events (intermediate a1, final a2, final b1) must remain completely intact and detached.
	require.Equal(t, bytes.Repeat([]byte{0xAA}, 64), sealed.Accounts[0].Data)
	require.Equal(t, bytes.Repeat([]byte{0xBB}, 64), sealed.Accounts[1].Data)
	require.Equal(t, bytes.Repeat([]byte{0xCC}, 64), sealed.Accounts[2].Data)
	require.False(t, pa.ContainsSlice(sealed.Accounts[0].Data))
	require.False(t, pa.ContainsSlice(sealed.Accounts[1].Data))
	require.False(t, pa.ContainsSlice(sealed.Accounts[2].Data))
	// Final writes a2 and b1 should have zero-copy adopted detachedA2/detachedB1!
	require.Equal(t, &detachedA2[0], &sealed.Accounts[1].Data[0])
	require.Equal(t, &detachedB1[0], &sealed.Accounts[2].Data[0])
}

func TestFeedBeginMetadataGroupPartialRollback(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	hub := feed.NewHub(cfg)
	defer hub.Close()

	_, err := hub.Subscribe(t.Context(), "txs", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{
		"t": {AllTransactions: true},
	})
	require.NoError(t, err)

	fc := openFeedBlockCaptureWithHub(hub, hub.UnionFilter(), 600, 599, 2, true)
	require.NotNil(t, fc)

	tx0 := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message:    solana.Message{AccountKeys: []solana.PublicKey{{1}}},
	}
	// tx1 has an unresolved V0 address table lookup -> forces early nil return!
	tx1 := &solana.Transaction{
		Signatures: []solana.Signature{{2}},
		Message:    solana.Message{AccountKeys: []solana.PublicKey{{2}}},
	}
	_, _ = tx1.Message.SetVersion(solana.MessageVersionV0)
	tx1.Message.SetAddressTableLookups([]solana.MessageAddressTableLookup{
		{AccountKey: solana.PublicKey{9}, WritableIndexes: []byte{0}},
	})

	slotCtx := &sealevel.SlotCtx{Slot: 600}
	grp := fc.beginMetadataGroup(slotCtx, []*solana.Transaction{tx0, tx1}, 0)
	require.Nil(t, grp)
	require.False(t, fc.txSlot(0).metaEnabled, "early abort must clear metaEnabled on prior slots")
	require.False(t, fc.txSlot(1).metaEnabled)
}
