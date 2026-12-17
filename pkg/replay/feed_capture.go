package replay

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

var (
	feedHub       atomic.Pointer[feed.Hub]
	feedBankViews atomic.Pointer[bankview.Publisher]

	feedGenCounter   atomic.Uint64
	feedWriteVersion atomic.Uint64
)

// SetFeedHub installs the global in-node update feed hub (or nil to disable).
func SetFeedHub(h *feed.Hub) {
	feedHub.Store(h)
}

// FeedHub returns the active update feed hub, or nil when disabled.
func FeedHub() *feed.Hub {
	return feedHub.Load()
}

// SetFeedBankViews installs a fallback bankview.Publisher for feed commitment
// lifecycle and Yellowstone unary calls when the HTTP RPC server is disabled.
func SetFeedBankViews(p *bankview.Publisher) {
	feedBankViews.Store(p)
}

// FeedBankViews returns the fallback bankview.Publisher, if configured.
func FeedBankViews() *bankview.Publisher {
	return feedBankViews.Load()
}

// AttachFeedBankViewListener connects p's non-blocking FeedListener to hub
// without disturbing the primary WebSocket PubSub listener.
func AttachFeedBankViewListener(p *bankview.Publisher, hub *feed.Hub) {
	if p == nil {
		return
	}
	if hub == nil {
		p.SetFeedListener(nil)
		return
	}
	p.SetFeedListener(&bankview.FeedListener{
		OnLevel: func(level bankview.Level, v *bankview.View) {
			if v == nil {
				return
			}
			switch level {
			case bankview.Notarized:
				hub.MarkNotarized(v.Slot, v.BlockID)
			case bankview.Finalized:
				hub.MarkFinalized(v.Slot, v.BlockID)
			case bankview.Durable:
				hub.MarkDurable(v.Slot)
			}
		},
		OnAbandon: func(fromSlot uint64) {
			hub.Abandon(fromSlot, "fork switch")
		},
		OnReset: func() {
			hub.Reset()
		},
	})
}

func nextFeedGen() uint64 {
	return feedGenCounter.Add(1)
}

func nextFeedWriteVersion() uint64 {
	return feedWriteVersion.Add(1)
}

const (
	feedMatchUnchecked uint32 = iota
	feedMatchNo
	feedMatchNonVote
	feedMatchVote
)

// feedTxSlot captures one transaction's events without sharing mutable state
// across parallel workers.
type feedTxSlot struct {
	parent       *feedBlockCapture
	txIndex      int32
	matchedTx    bool
	matchState   atomic.Uint32
	tx           *solana.Transaction
	sig          solana.Signature
	loaded       feed.LoadedAddresses
	isVote       bool
	preBalances  []uint64
	postBalances []uint64
	fee          uint64
	computeUnits uint64
	costUnits    uint64
	hasCostUnits bool
	errBytes     []byte
	txRecorded   bool
	accounts     []feed.AccountEvent

	metaEnabled       bool
	metaCharge        uint64
	hasFullMeta       bool
	logs              []string
	inner             []feed.InnerInstructionGroup
	returnData        *feed.ReturnData
	preTokenBalances  []feed.TokenBalance
	postTokenBalances []feed.TokenBalance
}

type feedChargeShard struct {
	pending atomic.Uint64
	_       [56]byte
}

// feedBlockCapture buffers matched events for one executing bank until the
// bank finishes verification and consensus acceptance.
type feedBlockCapture struct {
	hub                 *feed.Hub
	union               *feed.UnionFilter
	bank                feed.BankID
	parent              uint64
	maxBytes            uint64
	hasTxInterest       bool
	fullTxMeta          bool
	allowPrivate        bool
	historyMode         bool
	streaming           bool
	directMappingFrozen bool
	paramArena          *arena.Arena[byte]
	flushedTx           int
	metaCapturedTxs     int
	clockTime           int64
	metaBudget          metadataBudget
	localWriteSeq       atomic.Uint64
	mintCache           *blockTokenMintCache

	chargeShards [8]feedChargeShard
	usedBytes    atomic.Uint64
	overflow     atomic.Bool

	txSlots               []feedTxSlot
	txSlotsPooled         bool
	dataSlabs             [8]feedSlab[byte]
	acctSlabs             [8]feedSlab[feed.AccountEvent]
	u64Slabs              [8]feedSlab[uint64]
	logSlabs              [8]sealevel.LogSlab
	innerIxSlabs          [8]feedSlab[feed.InnerInstruction]
	innerGrpSlabs         [8]feedSlab[feed.InnerInstructionGroup]
	tokBalSlabs           [8]feedSlab[feed.TokenBalance]
	hasDeferredArena      atomic.Bool
	bankEndMu             sync.Mutex
	bankEndAccounts       []feed.AccountEvent
	bankEndDone           bool
	totalModifiedAccounts uint64

	// Pre-sealed flat slices prepared off the replay thread in parallel with
	// CalculateBankHash so seal() is O(1) after consensus acceptance.
	preSealed    bool
	preTxs       []feed.TxEvent
	preAccts     []feed.AccountEvent
	preAcctBytes uint64
	preEntries   []feed.EntryEvent
}

var feedMintCachePool = sync.Pool{
	New: func() any {
		return new(blockTokenMintCache)
	},
}

func acquireFeedMintCache() *blockTokenMintCache {
	c := feedMintCachePool.Get().(*blockTokenMintCache)
	return c
}

func releaseFeedMintCache(c *blockTokenMintCache) {
	if c == nil {
		return
	}
	for i := range c {
		c[i].Store(nil)
	}
	feedMintCachePool.Put(c)
}

// feedSlab packs per-transaction capture slices into contiguous chunks per
// shard so small allocations do not create per-tx heap objects.
type feedSlab[T any] struct {
	mu  sync.Mutex
	cur []T
	_   [32]byte // pad to own cache line
}

func (sl *feedSlab[T]) alloc(n, chunkSize int) []T {
	if n <= 0 {
		return nil
	}
	sl.mu.Lock()
	if len(sl.cur) < n {
		if n > chunkSize {
			chunkSize = n
		}
		sl.cur = make([]T, chunkSize)
	}
	dst := sl.cur[:n:n]
	sl.cur = sl.cur[n:]
	sl.mu.Unlock()
	return dst
}

func (sl *feedSlab[T]) allocEmpty(n, chunkSize int) []T {
	if n <= 0 {
		return nil
	}
	return sl.alloc(n, chunkSize)[:0]
}

func (sl *feedSlab[T]) copySlice(src []T, chunkSize int) []T {
	if len(src) == 0 {
		return nil
	}
	dst := sl.alloc(len(src), chunkSize)
	copy(dst, src)
	return dst
}

// feedPreTokenScratch backs LoadAndExecuteTransactionInput.PreTokenBalBuf and
// PreTokenMintBuf without escaping stack arrays on non-fullmeta transactions.
type feedPreTokenScratch struct {
	balances [8]transactionTokenFact
	mints    [4]feedInlineMint
}

var feedPreTokenScratchPool = sync.Pool{
	New: func() any { return &feedPreTokenScratch{} },
}

func acquireFeedPreTokenScratch() *feedPreTokenScratch {
	return feedPreTokenScratchPool.Get().(*feedPreTokenScratch)
}

func releaseFeedPreTokenScratch(s *feedPreTokenScratch) {
	if s == nil {
		return
	}
	// balances and mints are pointer-free value arrays always sliced [:0] before use.
	feedPreTokenScratchPool.Put(s)
}

var feedTxSlotPool sync.Pool

func acquireFeedTxSlots(n int) ([]feedTxSlot, bool) {
	if n <= 0 {
		return nil, false
	}
	if raw := feedTxSlotPool.Get(); raw != nil {
		if ptr, ok := raw.(*[]feedTxSlot); ok && cap(*ptr) >= n {
			return (*ptr)[:n], true
		}
	}
	return make([]feedTxSlot, n), true
}

func releaseFeedTxSlots(slots []feedTxSlot) {
	if cap(slots) == 0 || cap(slots) > 16384 {
		return
	}
	clear(slots)
	s := slots[:0]
	feedTxSlotPool.Put(&s)
}

func (c *feedBlockCapture) nextWriteVersion() uint64 {
	if c != nil && c.historyMode {
		return (c.bank.Slot << 20) | c.localWriteSeq.Add(1)
	}
	return (uint64(1) << 62) | nextFeedWriteVersion()
}

// assignWriteVersionsMonotonic fills zero WriteVersion entries with strictly
// increasing sequence numbers and reports whether the resulting slice is
// already in non-decreasing WriteVersion order (so callers can skip sorting).
func (c *feedBlockCapture) assignWriteVersionsMonotonic(accts []feed.AccountEvent) bool {
	need := 0
	for i := range accts {
		if accts[i].WriteVersion == 0 {
			need++
		}
	}
	if need == 0 {
		for i := 1; i < len(accts); i++ {
			if accts[i].WriteVersion < accts[i-1].WriteVersion {
				return false
			}
		}
		return true
	}
	allZero := need == len(accts)
	if c != nil && c.historyMode {
		end := c.localWriteSeq.Add(uint64(need))
		seq := end - uint64(need) + 1
		prefix := c.bank.Slot << 20
		for i := range accts {
			if accts[i].WriteVersion == 0 {
				accts[i].WriteVersion = prefix | seq
				seq++
			}
		}
		return allZero
	}
	end := feedWriteVersion.Add(uint64(need))
	seq := end - uint64(need) + 1
	const liveBit = uint64(1) << 62
	for i := range accts {
		if accts[i].WriteVersion == 0 {
			accts[i].WriteVersion = liveBit | seq
			seq++
		}
	}
	return allZero
}

func openFeedBlockCapture(slot, parent uint64, numTxs int) *feedBlockCapture {
	hub := feedHub.Load()
	if hub == nil {
		return nil
	}
	union := hub.UnionFilter()
	if union == nil {
		return nil
	}
	return openFeedBlockCaptureWithHub(hub, union, slot, parent, numTxs, false)
}

func openFeedBlockCaptureWithHub(hub *feed.Hub, union *feed.UnionFilter, slot, parent uint64, numTxs int, allowPrivate bool) *feedBlockCapture {
	if hub == nil || union == nil {
		return nil
	}
	hasTx := union.HasTxInterest()
	fullMeta := hub.Config().FullTxMetadata && hasTx
	c := &feedBlockCapture{
		hub:           hub,
		union:         union,
		bank:          feed.BankID{Slot: slot, Gen: nextFeedGen()},
		parent:        parent,
		maxBytes:      uint64(hub.Config().MaxBankCaptureMB) << 20,
		hasTxInterest: hasTx,
		fullTxMeta:    fullMeta,
		allowPrivate:  allowPrivate,
	}
	if fullMeta {
		c.mintCache = acquireFeedMintCache()
	}
	if numTxs > 0 && (union.HasAccountInterest() || union.HasTxInterest()) {
		c.txSlots, c.txSlotsPooled = acquireFeedTxSlots(numTxs)
		for i := range c.txSlots {
			c.txSlots[i].parent = c
			c.txSlots[i].txIndex = int32(i)
		}
	}
	return c
}

func (c *feedBlockCapture) ensureTxSlots(total int) {
	if c == nil || (!c.union.HasAccountInterest() && !c.union.HasTxInterest()) || total <= len(c.txSlots) {
		return
	}
	oldLen := len(c.txSlots)
	c.txSlots = append(c.txSlots, make([]feedTxSlot, total-oldLen)...)
	for i := oldLen; i < total; i++ {
		c.txSlots[i].parent = c
		c.txSlots[i].txIndex = int32(i)
	}
}

func (c *feedBlockCapture) txSlot(index int) *feedTxSlot {
	if c == nil || index < 0 || index >= len(c.txSlots) {
		return nil
	}
	return &c.txSlots[index]
}

const feedChargeQuantum = 64 << 10

func (c *feedBlockCapture) chargeBytes(n uint64) bool {
	return c.chargeBytesSharded(0, n)
}

func (c *feedBlockCapture) chargeBytesSharded(lane uint32, n uint64) bool {
	if c.overflow.Load() {
		return false
	}
	// When maxBytes is small (e.g. unit tests with <= 1 MiB budgets), account
	// directly so tight byte caps remain exact; for production budgets (>= 4 MiB),
	// accumulate into 8 cache-line-padded shards and flush in 64 KiB quanta to
	// eliminate cross-core MESI atomic bounces.
	if c.maxBytes > 0 && c.maxBytes < 4<<20 {
		after := c.usedBytes.Add(n)
		if after > c.maxBytes {
			c.overflow.Store(true)
			return false
		}
		return true
	}
	sh := &c.chargeShards[lane&7]
	pending := sh.pending.Add(n)
	if pending < feedChargeQuantum {
		return true
	}
	flushed := sh.pending.Swap(0)
	if flushed == 0 {
		return !c.overflow.Load()
	}
	after := c.usedBytes.Add(flushed)
	if c.maxBytes > 0 && after > c.maxBytes {
		c.overflow.Store(true)
		return false
	}
	return true
}

func (c *feedBlockCapture) totalChargedBytes() uint64 {
	total := c.usedBytes.Load()
	for i := range c.chargeShards {
		total += c.chargeShards[i].pending.Load()
	}
	return total
}

func (s *feedTxSlot) allowPrivate() bool {
	return s != nil && s.parent != nil && s.parent.allowPrivate
}

func (c *feedBlockCapture) setDirectMappingFrozen(slotCtx *sealevel.SlotCtx) {
	if c == nil || slotCtx == nil {
		return
	}
	c.directMappingFrozen = slotCtx.Replay &&
		slotCtx.Features != nil &&
		slotCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) &&
		slotCtx.Features.IsActive(features.AccountDataDirectMapping)
	if slotCtx.Replay {
		c.paramArena = slotCtx.SerializedParameterArena
	}
}

func (s *feedTxSlot) resolveMatch(tx *solana.Transaction) (matched, isVote bool) {
	switch s.matchState.Load() {
	case feedMatchNo:
		return false, false
	case feedMatchNonVote:
		return true, false
	case feedMatchVote:
		return true, true
	}
	if tx == nil {
		return false, false
	}
	var sig solana.Signature
	hasSig := len(tx.Signatures) > 0
	if hasSig {
		sig = tx.Signatures[0]
	}
	isVote = isSimpleVoteTransaction(tx)
	if !s.parent.union.MatchTx(tx.Message.AccountKeys, sig, hasSig, isVote) {
		s.matchState.Store(feedMatchNo)
		return false, false
	}
	if isVote {
		s.matchState.Store(feedMatchVote)
	} else {
		s.matchState.Store(feedMatchNonVote)
	}
	return true, isVote
}

func (s *feedTxSlot) wantsPreBalancesForTx(tx *solana.Transaction) bool {
	if s == nil || s.parent == nil || !s.parent.hasTxInterest {
		return false
	}
	matched, _ := s.resolveMatch(tx)
	return matched
}

func (s *feedTxSlot) wantsFullMeta() bool {
	return s != nil && s.metaEnabled
}

func (s *feedTxSlot) logSlab() *sealevel.LogSlab {
	if s == nil || s.parent == nil {
		return nil
	}
	return &s.parent.logSlabs[uint32(s.txIndex)&7]
}

func (c *feedBlockCapture) capturesEveryFullMeta() bool {
	if c == nil || !c.fullTxMeta || len(c.txSlots) == 0 {
		return false
	}
	for i := range c.txSlots {
		if !c.txSlots[i].metaEnabled {
			return false
		}
	}
	return true
}

type feedMetaGroup struct {
	all bool
}

func (c *feedBlockCapture) beginMetadataGroup(slotCtx *sealevel.SlotCtx, txs []*solana.Transaction, base int) *feedMetaGroup {
	if c == nil || !c.fullTxMeta || slotCtx == nil || (slotCtx.PrivateReplay && !c.allowPrivate) || len(txs) == 0 {
		return nil
	}
	c.ensureTxSlots(base + len(txs))
	matchedCount := 0
	matchedKeys := 0
	for i, tx := range txs {
		if matched, _ := c.txSlots[base+i].resolveMatch(tx); !matched {
			continue
		}
		if tx.Message.NumLookups() > 0 && !tx.Message.IsResolved() {
			for j := 0; j < i; j++ {
				c.txSlots[base+j].metaEnabled = false
			}
			return nil
		}
		if matchedKeys > metadataGroupKeyLimit-len(tx.Message.AccountKeys) {
			for j := 0; j < i; j++ {
				c.txSlots[base+j].metaEnabled = false
			}
			return nil
		}
		matchedKeys += len(tx.Message.AccountKeys)
		matchedCount++
		c.txSlots[base+i].metaEnabled = true
	}
	if matchedCount == 0 {
		return nil
	}
	if c.metaCapturedTxs > metadataTransactionLimit || matchedCount > metadataTransactionLimit-c.metaCapturedTxs ||
		uint64(matchedKeys)*384+uint64(matchedCount)*128 > metadataGroupLimit {
		for i := range txs {
			c.txSlots[base+i].metaEnabled = false
		}
		return nil
	}
	c.metaCapturedTxs += matchedCount
	return &feedMetaGroup{all: matchedCount == len(txs)}
}

func (c *feedBlockCapture) finishMetadataGroup(_ *feedMetaGroup, _, _ int) {
	// Token balances are resolved directly in parallel inside finishFullMeta.
}

func (s *feedTxSlot) prepareFullMeta(slotCtx *sealevel.SlotCtx, tx *solana.Transaction) bool {
	if s == nil || s.parent == nil || !s.metaEnabled || tx == nil || slotCtx == nil {
		return false
	}
	tmp := transactionMetadata{charge: s.metaCharge}
	if err := tmp.reserve(&s.parent.metaBudget, uint64(metadataRecordBaseCharge)+uint64(len(tx.Message.AccountKeys))*metadataRecordKeyCharge); err != nil {
		return false
	}
	s.metaCharge = tmp.charge
	return true
}

func (s *feedTxSlot) finishFullMeta(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, output *LoadAndExecuteTransactionOutput) {
	if s == nil || s.parent == nil || !s.metaEnabled || tx == nil || slotCtx == nil || output == nil {
		return
	}
	if output.ExecCtx != nil && output.ExecCtx.InnerInstructionsCaptureError != nil {
		return
	}
	lane := uint32(s.txIndex)
	tmp := transactionMetadata{charge: s.metaCharge}
	if err := tmp.reserveExecution(&s.parent.metaBudget, output.ExecCtx); err != nil {
		return
	}
	if result := output.ProcessingResult.TransactionError; result != nil && result.ErrorType == TransactionErrorInstructionError && result.InstructionError != nil && instrErrKeptAsText(result.InstructionError) && len(result.InstructionError.Error()) > metadataErrorTextLimit {
		return
	}
	preSnap := output.PreTokenSnap
	if !output.HasPreTokenSnap {
		var err error
		preSnap, err = captureFeedTokenSnapshotFromSlotCtx(slotCtx, tx)
		if err != nil {
			return
		}
	}
	var txMemoBuf [8]feedInlineMint
	txMemo := txMemoBuf[:0]
	allowGlobalMintCache := !s.parent.historyMode && !slotCtx.PrivateReplay &&
		!slotCtx.DeferVoteCachePublication && slotCtx.AccountsDb != nil
	tokSlab := &s.parent.tokBalSlabs[lane&7]
	var preBal []feed.TokenBalance
	if len(preSnap.Balances) > 0 {
		var err error
		preBal, txMemo, err = resolveFeedTokenBalancesInto(preSnap, slotCtx, s.parent.mintCache, txMemo, allowGlobalMintCache, tokSlab.allocEmpty(len(preSnap.Balances), 256))
		if err != nil {
			return
		}
	}
	var postBal []feed.TokenBalance
	if output.HasPreTokenSnap && !preSnap.HasTokenProgram {
		// No SPL Token / Token-2022 program in transaction keys: skip post scan completely.
		postBal = preBal
	} else if output.ProcessingResult.TransactionError != nil {
		// A failed transaction commits only the fee payer (and optional SystemProgram
		// nonce advance), never modifying any SPL token account or mint.
		postBal = preBal
	} else if output.ExecCtx != nil && !txTouchedTokenAccount(tx, &output.ExecCtx.TransactionContext.Accounts, preSnap.Balances) {
		// No token-program owned account was touched during execution; post
		// token balances match pre token balances without rescanning.
		postBal = preBal
	} else {
		var postSnap feedTokenSnapshot
		if output.ExecCtx != nil {
			var postBalBuf [8]transactionTokenFact
			var postMintBuf [4]feedInlineMint
			postSnap = captureFeedTokenSnapshotFromExecAssumedToken(tx, &output.ExecCtx.TransactionContext.Accounts, postBalBuf[:0], postMintBuf[:0])
		} else {
			var err error
			postSnap, err = captureFeedTokenSnapshotFromSlotCtx(slotCtx, tx)
			if err != nil {
				return
			}
		}
		if len(postSnap.Balances) > 0 {
			var err error
			postBal, txMemo, err = resolveFeedTokenBalancesInto(postSnap, slotCtx, s.parent.mintCache, txMemo, allowGlobalMintCache, tokSlab.allocEmpty(len(postSnap.Balances), 256))
			if err != nil {
				return
			}
		}
	}
	s.metaCharge = tmp.charge
	s.preTokenBalances = preBal
	s.postTokenBalances = postBal
	if output.Instrs != nil {
		s.costUnits = costmodel.ActualTransactionCostUnits(tx, output.Instrs, s.computeUnits, uint64(output.LoadedAccountsDataSize), slotCtx.Features)
		s.hasCostUnits = true
	}
	var extraCharge uint64
	if output.ExecCtx != nil {
		if recorder, ok := output.ExecCtx.Log.(*sealevel.LogRecorder); ok && recorder.Logs != nil {
			s.logs = recorder.Logs
			extraCharge += uint64(len(s.logs))*48 + uint64(recorder.RecordedBytes())
		} else {
			s.logs = []string{}
		}
		s.inner = assembleFeedInnerInstructionsWithSlabs(output.ExecCtx, &s.parent.innerIxSlabs[lane&7], &s.parent.innerGrpSlabs[lane&7])
		if len(s.inner) > 0 {
			extraCharge += uint64(len(s.inner))*32 + uint64(len(output.ExecCtx.InnerInstrs))*64 + uint64(output.ExecCtx.RecordedInnerInstructionBytes())
		}
		program, data := output.ExecCtx.TransactionContext.ReturnData()
		if len(data) > 0 {
			s.returnData = &feed.ReturnData{
				ProgramID: program,
				Data:      s.copyDataIntoSlab(data),
			}
			extraCharge += uint64(64 + len(data))
		}
	} else {
		s.logs = []string{}
	}
	if extraCharge > 0 && !s.parent.chargeBytesSharded(uint32(s.txIndex), extraCharge) {
		s.logs = nil
		s.inner = nil
		s.returnData = nil
		s.preTokenBalances = nil
		s.postTokenBalances = nil
		s.costUnits = 0
		s.hasCostUnits = false
		return
	}
	s.hasFullMeta = true
}

func assembleFeedInnerInstructionsWithSlabs(execCtx *sealevel.ExecutionCtx, ixSlab *feedSlab[feed.InnerInstruction], grpSlab *feedSlab[feed.InnerInstructionGroup]) []feed.InnerInstructionGroup {
	n := len(execCtx.InnerInstrs)
	if n == 0 {
		return nil
	}
	// Fast path: execution records CPIs in monotonically non-decreasing TopLevelIdx order.
	monotonic := true
	groups := 1
	prevIdx := execCtx.InnerInstrs[0].TopLevelIdx
	for i := 1; i < n; i++ {
		idx := execCtx.InnerInstrs[i].TopLevelIdx
		if idx < prevIdx {
			monotonic = false
			break
		}
		if idx != prevIdx {
			groups++
			prevIdx = idx
		}
	}
	if monotonic {
		var flat []feed.InnerInstruction
		if ixSlab != nil {
			flat = ixSlab.alloc(n, 256)
		} else {
			flat = make([]feed.InnerInstruction, n)
		}
		var res []feed.InnerInstructionGroup
		if grpSlab != nil {
			res = grpSlab.allocEmpty(groups, 128)
		} else {
			res = make([]feed.InnerInstructionGroup, 0, groups)
		}
		start := 0
		curIdx := execCtx.InnerInstrs[0].TopLevelIdx
		for i := 0; i < n; i++ {
			r := &execCtx.InnerInstrs[i]
			if r.TopLevelIdx != curIdx {
				res = append(res, feed.InnerInstructionGroup{
					Index:        curIdx,
					Instructions: flat[start:i:i],
				})
				start = i
				curIdx = r.TopLevelIdx
			}
			flat[i] = feed.InnerInstruction{
				ProgramIDIndex: r.ProgramIdIndex,
				Accounts:       r.Accounts,
				Data:           r.Data,
				StackHeight:    uint32(r.StackHeight),
			}
		}
		res = append(res, feed.InnerInstructionGroup{
			Index:        curIdx,
			Instructions: flat[start:n:n],
		})
		return res
	}
	// Fallback for non-monotonic synthetic test traces.
	byTop := make(map[uint8][]feed.InnerInstruction)
	order := make([]uint8, 0, 4)
	for i := range execCtx.InnerInstrs {
		r := &execCtx.InnerInstrs[i]
		if _, seen := byTop[r.TopLevelIdx]; !seen {
			order = append(order, r.TopLevelIdx)
		}
		byTop[r.TopLevelIdx] = append(byTop[r.TopLevelIdx], feed.InnerInstruction{
			ProgramIDIndex: r.ProgramIdIndex,
			Accounts:       r.Accounts,
			Data:           r.Data,
			StackHeight:    uint32(r.StackHeight),
		})
	}
	res := make([]feed.InnerInstructionGroup, 0, len(order))
	for _, idx := range order {
		res = append(res, feed.InnerInstructionGroup{
			Index:        idx,
			Instructions: byTop[idx],
		})
	}
	return res
}

func (s *feedTxSlot) clearFields() {
	s.matchedTx = false
	s.tx = nil
	s.sig = solana.Signature{}
	s.loaded = feed.LoadedAddresses{}
	s.isVote = false
	s.preBalances = nil
	s.postBalances = nil
	s.fee = 0
	s.computeUnits = 0
	s.costUnits = 0
	s.hasCostUnits = false
	s.errBytes = nil
	s.txRecorded = false
	s.accounts = nil
	s.hasFullMeta = false
	s.logs = nil
	s.inner = nil
	s.returnData = nil
	s.preTokenBalances = nil
	s.postTokenBalances = nil
}

func (s *feedTxSlot) begin(tx *solana.Transaction) bool {
	if s == nil || s.parent == nil || tx == nil {
		return false
	}
	// Fast path for account-only subscriptions (e.g. busy_owner): skip all
	// per-tx field clearing, signature copying, IsVote and MatchTx work;
	// recordSuccessCommit/recordFailedCommit read tx.Signatures[0] lazily on hit.
	if !s.parent.hasTxInterest {
		if s.tx != nil || s.matchedTx || s.txRecorded || len(s.accounts) > 0 || s.hasFullMeta {
			s.clearFields()
		}
		return false
	}
	// Avoid redundant GC write barriers when slot is fresh from acquireFeedTxSlots.
	if s.tx != nil || s.matchedTx || s.txRecorded || len(s.accounts) > 0 || s.hasFullMeta {
		s.clearFields()
	}

	if len(tx.Signatures) > 0 {
		s.sig = tx.Signatures[0]
	}
	s.tx = tx
	matched, isVote := s.resolveMatch(tx)
	if !matched {
		return false
	}
	s.isVote = isVote
	s.matchedTx = true
	s.loaded = extractLoadedAddresses(tx)
	return true
}

func extractLoadedAddresses(tx *solana.Transaction) feed.LoadedAddresses {
	if tx == nil || tx.Message.GetVersion() != solana.MessageVersionV0 || !tx.Message.IsResolved() {
		return feed.LoadedAddresses{}
	}
	nLookups := tx.Message.NumLookups()
	if nLookups == 0 || nLookups > len(tx.Message.AccountKeys) {
		return feed.LoadedAddresses{}
	}
	numStatic := len(tx.Message.AccountKeys) - nLookups
	numWritable := tx.Message.AddressTableLookups.NumWritableLookups()
	keys := tx.Message.AccountKeys
	var loaded feed.LoadedAddresses
	if numWritable > 0 && numStatic+numWritable <= len(keys) {
		loaded.Writable = keys[numStatic : numStatic+numWritable : numStatic+numWritable]
	}
	if numStatic+numWritable < len(keys) {
		loaded.Readonly = keys[numStatic+numWritable : len(keys) : len(keys)]
	}
	return loaded
}

func readBalancesFromSlotCtx(slotCtx *sealevel.SlotCtx, keys []solana.PublicKey) []uint64 {
	out := make([]uint64, len(keys))
	if slotCtx == nil {
		return out
	}
	for i, k := range keys {
		a, err := slotCtx.GetAccountShared(k)
		if err != nil && errors.Is(err, accounts.ErrAccountNotFound) {
			if bankSysvars := slotCtx.BankSysvars(); bankSysvars != nil {
				if sv, ok := bankSysvars.AccountView(k); ok {
					a, err = sv, nil
				}
			}
			if err != nil && slotCtx.UnrootedRead != nil {
				a, err = slotCtx.UnrootedRead.GetAccount(slotCtx.Slot, k)
			}
			if err != nil && slotCtx.AccountsDb != nil {
				a, err = slotCtx.AccountsDb.GetAccount(slotCtx.Slot, k)
			}
		}
		if err == nil && a != nil {
			out[i] = a.Lamports
		}
	}
	return out
}

func (s *feedTxSlot) setPreBalances(pre []uint64, slotCtx *sealevel.SlotCtx, tx *solana.Transaction) {
	if s == nil || !s.matchedTx || len(s.preBalances) > 0 {
		return
	}
	if len(pre) == len(tx.Message.AccountKeys) {
		s.preBalances = pre
		return
	}
	s.preBalances = readBalancesFromSlotCtx(slotCtx, tx.Message.AccountKeys)
}

func (s *feedTxSlot) allocBalancePair(n int) []uint64 {
	if s == nil || s.parent == nil || n <= 0 {
		return nil
	}
	return s.parent.u64Slabs[uint32(s.txIndex)&7].alloc(2*n, 8192)
}

// allocPostBalances carves postBalances from preBalances' 2*n backing buffer
// when available, clamping preBalances' cap so neither slice can alias on append.
func (s *feedTxSlot) allocPostBalances(n int) []uint64 {
	if n == 0 {
		return nil
	}
	if len(s.preBalances) == n && cap(s.preBalances) >= 2*n {
		full := s.preBalances[:2*n]
		s.preBalances = full[:n:n]
		return full[n : 2*n : 2*n]
	}
	if len(s.preBalances) > 0 {
		s.preBalances = s.preBalances[:len(s.preBalances):len(s.preBalances)]
	}
	if s.parent != nil {
		return s.parent.u64Slabs[uint32(s.txIndex)&7].alloc(n, 8192)
	}
	return make([]uint64, n)
}

func (s *feedTxSlot) copyDataIntoSlab(src []byte) []byte {
	return s.parent.dataSlabs[uint32(s.txIndex)&7].copySlice(src, 64<<10)
}

func (s *feedTxSlot) recordSuccessCommit(txAccts *sealevel.TransactionAccounts, tx *solana.Transaction, feeInfo *fees.TxFeeInfo, cu uint64) {
	if s == nil || s.parent == nil {
		return
	}
	fc := s.parent
	var totalCharge uint64
	if fc.union.HasAccountInterest() && txAccts != nil {
		nTouched := min(len(txAccts.Accounts), len(txAccts.Touched))
		var matchedBuf [32]int
		matched := matchedBuf[:0]
		var zeroAcct accounts.Account
		for i := 0; i < nTouched; i++ {
			if !txAccts.Touched[i] {
				continue
			}
			acct := txAccts.Accounts[i]
			if acct == nil {
				continue
			}
			if acct.Lamports == 0 {
				if !fc.union.MatchAccount(acct.Key, solana.PublicKey{}) {
					continue
				}
			} else if !fc.union.MatchAccount(acct.Key, solana.PublicKey(acct.Owner)) {
				continue
			}
			matched = append(matched, i)
		}
		if len(matched) > 0 {
			sig := s.sig
			if !s.matchedTx && tx != nil && len(tx.Signatures) > 0 {
				sig = tx.Signatures[0]
			}
			dst := fc.acctSlabs[uint32(s.txIndex)&7].alloc(len(matched), 256)
			for k, idx := range matched {
				acct := txAccts.Accounts[idx]
				if acct.Lamports == 0 {
					zeroAcct = accounts.Account{Key: acct.Key, RentEpoch: math.MaxUint64}
					acct = &zeroAcct
				}
				ev, cost := fc.captureAccountEventSlab(acct, 0, s.txIndex, sig, false, s)
				totalCharge += cost
				dst[k] = ev
			}
			s.accounts = dst
		}
	}
	if s.matchedTx && tx != nil {
		n := len(tx.Message.AccountKeys)
		post := s.allocPostBalances(n)
		if txAccts != nil {
			for i := 0; i < n && i < len(txAccts.Accounts); i++ {
				if acct := txAccts.Accounts[i]; acct != nil && !acct.IsDummy {
					post[i] = acct.Lamports
				}
			}
		}
		var fee uint64
		if feeInfo != nil {
			fee = feeInfo.TotalFee
		}
		totalCharge += uint64(256 + n*16)
		if !fc.chargeBytesSharded(uint32(s.txIndex), totalCharge) {
			s.accounts = nil
			return
		}
		s.postBalances = post
		s.fee = fee
		s.computeUnits = cu
		s.errBytes = nil
		s.txRecorded = true
		return
	}
	if totalCharge > 0 && !fc.chargeBytesSharded(uint32(s.txIndex), totalCharge) {
		s.accounts = nil
	}
}

func (s *feedTxSlot) recordFailedCommit(
	slotCtx *sealevel.SlotCtx,
	tx *solana.Transaction,
	payerAcct *accounts.Account,
	noncePubkey solana.PublicKey,
	didAdvanceNonce bool,
	feeInfo *fees.TxFeeInfo,
	cu uint64,
	txErr *TransactionError,
) {
	if s == nil || s.parent == nil {
		return
	}
	cap := s.parent
	if cap.union.HasAccountInterest() {
		sig := s.sig
		if !s.matchedTx && tx != nil && len(tx.Signatures) > 0 {
			sig = tx.Signatures[0]
		}
		var localBuf [2]feed.AccountEvent
		local := localBuf[:0]
		var failAcctCost uint64
		if payerAcct != nil {
			normPayer := payerAcct
			var zeroPayer accounts.Account
			if payerAcct.Lamports == 0 {
				zeroPayer = accounts.Account{Key: payerAcct.Key, RentEpoch: math.MaxUint64}
				normPayer = &zeroPayer
			}
			if cap.union.MatchAccount(normPayer.Key, solana.PublicKey(normPayer.Owner)) {
				ev, cost := cap.captureAccountEventSlab(normPayer, 0, s.txIndex, sig, false, s)
				failAcctCost += cost
				local = append(local, ev)
			}
		}
		if didAdvanceNonce && slotCtx != nil {
			if nonceAcct, err := slotCtx.GetAccountShared(noncePubkey); err == nil && nonceAcct != nil {
				if cap.union.MatchAccount(nonceAcct.Key, solana.PublicKey(nonceAcct.Owner)) {
					ev, cost := cap.captureAccountEventSlab(nonceAcct, 0, s.txIndex, sig, false, s)
					failAcctCost += cost
					local = append(local, ev)
				}
			}
		}
		if len(local) > 0 {
			if !cap.chargeBytesSharded(uint32(s.txIndex), failAcctCost) {
				return
			}
			s.accounts = cap.acctSlabs[uint32(s.txIndex)&7].copySlice(local, 256)
		}
	}
	if s.matchedTx && tx != nil {
		var post []uint64
		if !didAdvanceNonce && payerAcct != nil && len(s.preBalances) == len(tx.Message.AccountKeys) && len(s.preBalances) > 0 {
			post = s.allocPostBalances(len(s.preBalances))
			copy(post, s.preBalances)
			post[0] = payerAcct.Lamports
		} else {
			if len(s.preBalances) > 0 {
				s.preBalances = s.preBalances[:len(s.preBalances):len(s.preBalances)]
			}
			post = readBalancesFromSlotCtx(slotCtx, tx.Message.AccountKeys)
		}
		s.finishErrorTx(post, feeInfo, cu, txErr)
	}
}

func (s *feedTxSlot) recordNoOp(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, feeInfo *fees.TxFeeInfo, cu uint64, txErr *TransactionError) {
	if s == nil || s.parent == nil || !s.matchedTx || tx == nil {
		return
	}
	var post []uint64
	if len(s.preBalances) == 0 {
		post = readBalancesFromSlotCtx(slotCtx, tx.Message.AccountKeys)
	} else {
		post = s.allocPostBalances(len(s.preBalances))
		copy(post, s.preBalances)
	}
	s.finishErrorTx(post, feeInfo, cu, txErr)
}

func (s *feedTxSlot) finishErrorTx(post []uint64, feeInfo *fees.TxFeeInfo, cu uint64, txErr *TransactionError) {
	var fee uint64
	if feeInfo != nil {
		fee = feeInfo.TotalFee
	}
	errBincode := EncodeTransactionErrorBincode(txErr)
	if !s.parent.chargeBytesSharded(uint32(s.txIndex), uint64(256+len(post)*16+len(errBincode))) {
		return
	}
	s.postBalances = post
	s.fee = fee
	s.computeUnits = cu
	s.errBytes = errBincode
	s.txRecorded = true
}

func buildAccountEvent(bank feed.BankID, acct *accounts.Account, data []byte, writeVer uint64, txIdx int32, sig solana.Signature) (feed.AccountEvent, uint64) {
	return feed.AccountEvent{
		Bank:         bank,
		Pubkey:       acct.Key,
		Lamports:     acct.Lamports,
		Owner:        solana.PublicKey(acct.Owner),
		Executable:   acct.Executable,
		RentEpoch:    acct.RentEpoch,
		Data:         data,
		WriteVersion: writeVer,
		TxIndex:      txIdx,
		Signature:    sig,
	}, uint64(208 + len(data))
}

func (c *feedBlockCapture) captureAccountEventSlab(acct *accounts.Account, writeVer uint64, txIdx int32, sig solana.Signature, alreadyDetached bool, slabSlot *feedTxSlot) (feed.AccountEvent, uint64) {
	inArena := c.paramArena != nil && c.paramArena.ContainsSlice(acct.Data)
	if inArena && !c.streaming && slabSlot != nil {
		if !c.hasDeferredArena.Load() {
			c.hasDeferredArena.Store(true)
		}
		var data []byte
		if len(acct.Data) > 0 {
			data = acct.Data[:len(acct.Data):len(acct.Data)]
		}
		return buildAccountEvent(c.bank, acct, data, writeVer, txIdx, sig)
	}
	canShare := alreadyDetached || (c.directMappingFrozen && !inArena) || (c.paramArena != nil && !inArena)
	if canShare && (len(acct.Data) == 0 || cap(acct.Data)-len(acct.Data) <= len(acct.Data)/8) {
		var data []byte
		if len(acct.Data) > 0 {
			data = acct.Data[:len(acct.Data):len(acct.Data)]
		}
		return buildAccountEvent(c.bank, acct, data, writeVer, txIdx, sig)
	}
	if slabSlot != nil {
		return buildAccountEvent(c.bank, acct, slabSlot.copyDataIntoSlab(acct.Data), writeVer, txIdx, sig)
	}
	return cloneAccountEvent(c.bank, acct, writeVer, txIdx, sig)
}

// detachArenaSlices guarantees that no AccountEvent.Data returned from
// preSealOwned or seal aliases SerializedParameterArena or pins oversized
// slack capacity. It copies only the minority of intermediate writes whose
// Data was not already adopted from compileAccountsWithPrehash.
func (c *feedBlockCapture) detachArenaSlices(accts []feed.AccountEvent) {
	if c == nil || len(accts) == 0 || !c.hasDeferredArena.Load() {
		return
	}
	pa := c.paramArena
	var slab []byte
	for i := range accts {
		d := accts[i].Data
		n := len(d)
		if n == 0 {
			continue
		}
		needCopy := (pa != nil && pa.ContainsSlice(d)) || (cap(d)-n > n/8)
		if !needCopy {
			continue
		}
		if len(slab) < n {
			chunkSize := 64 << 10
			if n > chunkSize {
				chunkSize = n
			}
			slab = make([]byte, chunkSize)
		}
		dst := slab[:n:n]
		slab = slab[n:]
		copy(dst, d)
		accts[i].Data = dst
	}
}

// feedLastKeyEntry is a pointer-free open-addressed entry for bank-end account
// reconciliation. slotIdx == -1 marks a key already emitted at bank-end.
type feedLastKeyEntry struct {
	key     solana.PublicKey
	epoch   uint32
	slotIdx int32
	acctIdx int32
}

type feedLastKeyTable struct {
	entries []feedLastKeyEntry
	mask    uint64
	epoch   uint32
}

var feedLastKeyTablePool = sync.Pool{
	New: func() any {
		return &feedLastKeyTable{}
	},
}

func feedHashPubkey(k solana.PublicKey) uint64 {
	h := binary.LittleEndian.Uint64(k[0:8]) * 0x9e3779b97f4a7c15
	h ^= binary.LittleEndian.Uint64(k[8:16]) * 0xbf58476d1ce4e5b9
	h ^= binary.LittleEndian.Uint64(k[16:24]) * 0x94d049bb133111eb
	h ^= binary.LittleEndian.Uint64(k[24:32])
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	return h ^ (h >> 27)
}

func acquireFeedLastKeyTable(need int) *feedLastKeyTable {
	t := feedLastKeyTablePool.Get().(*feedLastKeyTable)
	capPow2 := 64
	for capPow2 < need*2 {
		capPow2 <<= 1
	}
	if len(t.entries) < capPow2 {
		t.entries = make([]feedLastKeyEntry, capPow2)
		t.mask = uint64(capPow2 - 1)
		t.epoch = 1
	} else {
		t.epoch++
		if t.epoch == 0 {
			clear(t.entries)
			t.epoch = 1
		}
	}
	return t
}

func releaseFeedLastKeyTable(t *feedLastKeyTable) {
	if t == nil {
		return
	}
	if len(t.entries) > 1<<18 {
		t.entries = nil
		t.mask = 0
	}
	feedLastKeyTablePool.Put(t)
}

func (t *feedLastKeyTable) lookup(k solana.PublicKey) *feedLastKeyEntry {
	idx := feedHashPubkey(k) & t.mask
	ep := t.epoch
	for {
		e := &t.entries[idx]
		if e.epoch != ep {
			e.key = k
			e.epoch = ep
			e.slotIdx = -2 // unset
			e.acctIdx = 0
			return e
		}
		if e.key == k {
			return e
		}
		idx = (idx + 1) & t.mask
	}
}

func cloneAccountEvent(bank feed.BankID, acct *accounts.Account, writeVer uint64, txIdx int32, sig solana.Signature) (feed.AccountEvent, uint64) {
	var dataCopy []byte
	if len(acct.Data) > 0 {
		dataCopy = make([]byte, len(acct.Data))
		copy(dataCopy, acct.Data)
	}
	return buildAccountEvent(bank, acct, dataCopy, writeVer, txIdx, sig)
}

func (c *feedBlockCapture) recordBankEndAccounts(modifiedAccts []*accounts.Account) {
	c.recordBankEndAccountsInternal(modifiedAccts, false)
}

func (c *feedBlockCapture) recordBankEndAccountsInternal(modifiedAccts []*accounts.Account, alreadyDetached bool) {
	if c == nil {
		return
	}
	c.bankEndMu.Lock()
	defer c.bankEndMu.Unlock()
	if c.bankEndDone {
		return
	}
	c.bankEndDone = true
	c.totalModifiedAccounts = uint64(len(modifiedAccts))
	if !c.union.HasAccountInterest() {
		return
	}

	// Build pointer-free epoch-stamped table of the last emitted state per
	// pubkey across all transaction slots (zero Go map allocs, zero GC scan).
	estTxAccts := 0
	for i := range c.txSlots {
		estTxAccts += len(c.txSlots[i].accounts)
	}
	table := acquireFeedLastKeyTable(max(estTxAccts, len(modifiedAccts)))
	defer releaseFeedLastKeyTable(table)

	for i := range c.txSlots {
		accts := c.txSlots[i].accounts
		for j := range accts {
			ev := &accts[j]
			e := table.lookup(ev.Pubkey)
			if e.slotIdx < 0 || ev.WriteVersion == 0 {
				e.slotIdx = int32(i)
				e.acctIdx = int32(j)
			} else {
				prev := &c.txSlots[e.slotIdx].accounts[e.acctIdx]
				if ev.WriteVersion >= prev.WriteVersion {
					e.slotIdx = int32(i)
					e.acctIdx = int32(j)
				}
			}
		}
	}

	pa := c.paramArena
	var endCost uint64
	var zeroAcct accounts.Account
	for _, acct := range modifiedAccts {
		if acct == nil {
			continue
		}
		if acct.Lamports == 0 {
			zeroAcct = accounts.Account{Key: acct.Key, RentEpoch: math.MaxUint64}
			acct = &zeroAcct
		}
		owner := solana.PublicKey(acct.Owner)
		if !c.union.MatchAccount(acct.Key, owner) {
			continue
		}
		e := table.lookup(acct.Key)
		if e.slotIdx == -1 {
			continue
		}
		prevSlot, prevAcct := e.slotIdx, e.acctIdx
		e.slotIdx = -1
		if prevSlot >= 0 {
			prev := &c.txSlots[prevSlot].accounts[prevAcct]
			if accountMatchesEvent(acct, prev) {
				// Adopt compileAccountsWithPrehash's already-detached immutable
				// slice when prev.Data still points into SerializedParameterArena,
				// avoiding a redundant copy during preSealOwned/seal.
				if alreadyDetached && len(acct.Data) > 0 && pa != nil && pa.ContainsSlice(prev.Data) &&
					!pa.ContainsSlice(acct.Data) && cap(acct.Data)-len(acct.Data) <= len(acct.Data)/8 {
					prev.Data = acct.Data[:len(acct.Data):len(acct.Data)]
				}
				continue
			}
		}
		ev, cost := c.captureAccountEventSlab(acct, 0, -1, solana.Signature{}, alreadyDetached, nil)
		endCost += cost
		c.bankEndAccounts = append(c.bankEndAccounts, ev)
	}
	if endCost > 0 && !c.chargeBytes(endCost) {
		c.bankEndAccounts = nil
		return
	}
}

func accountMatchesEvent(acct *accounts.Account, ev *feed.AccountEvent) bool {
	if acct.Lamports != ev.Lamports ||
		solana.PublicKey(acct.Owner) != ev.Owner ||
		acct.Executable != ev.Executable ||
		acct.RentEpoch != ev.RentEpoch ||
		len(acct.Data) != len(ev.Data) {
		return false
	}
	if len(acct.Data) == 0 || unsafe.SliceData(acct.Data) == unsafe.SliceData(ev.Data) {
		return true
	}
	return bytes.Equal(acct.Data, ev.Data)
}

func (c *feedBlockCapture) beginStreaming() {
	if c == nil || c.hub == nil || !c.hub.Config().StreamIntraSlot {
		return
	}
	c.streaming = true
	c.hub.PublishStreamOpenWithUnion(c.bank, c.parent, c.union)
}

func (c *feedBlockCapture) flushStreamingDelta() {
	if c == nil || !c.streaming || c.hub == nil {
		return
	}
	if c.flushedTx >= len(c.txSlots) {
		return
	}
	var txs []feed.TxEvent
	var accts []feed.AccountEvent
	for i := c.flushedTx; i < len(c.txSlots); i++ {
		sl := &c.txSlots[i]
		if sl.txRecorded {
			txs = append(txs, sl.toFeedTxEvent(c.bank))
		}
		if len(sl.accounts) > 0 {
			accts = append(accts, sl.accounts...)
		}
	}
	c.flushedTx = len(c.txSlots)
	if c.overflow.Load() {
		c.hub.PublishStreamDelta(&feed.CapturedDelta{
			Bank:             c.bank,
			Parent:           c.parent,
			Union:            c.union,
			Incomplete:       true,
			IncompleteReason: "per-bank capture byte budget exceeded",
		})
		return
	}
	if len(txs) == 0 && len(accts) == 0 {
		return
	}
	allMonotonic := c.assignWriteVersionsMonotonic(accts)
	if !allMonotonic {
		sortAccountEventsByWriteVersion(accts)
	}
	c.hub.PublishStreamDelta(&feed.CapturedDelta{
		Bank:     c.bank,
		Parent:   c.parent,
		Txs:      txs,
		Accounts: accts,
		Union:    c.union,
	})
}

func (c *feedBlockCapture) discardStreaming(reason string) {
	if c == nil || !c.streaming || c.hub == nil {
		return
	}
	c.hub.AbandonBank(c.bank, reason)
}

func (c *feedBlockCapture) captureClockTime(slotCtx *sealevel.SlotCtx) {
	if c == nil || slotCtx == nil {
		return
	}
	if bs := slotCtx.BankSysvars(); bs != nil {
		if clk, ok := bs.Clock(); ok && clk.Slot == c.bank.Slot && clk.UnixTimestamp != 0 {
			c.clockTime = clk.UnixTimestamp
			return
		}
	}
	acct, err := slotCtx.GetAccountShared(sealevel.SysvarClockAddr)
	if err != nil {
		if slotCtx.UnrootedRead != nil {
			acct, err = slotCtx.UnrootedRead.GetAccount(slotCtx.Slot, sealevel.SysvarClockAddr)
		}
		if err != nil && slotCtx.AccountsDb != nil {
			acct, err = slotCtx.AccountsDb.GetAccount(slotCtx.Slot, sealevel.SysvarClockAddr)
		}
	}
	if err == nil && acct != nil {
		if ts := clockTimeAt(acct, c.bank.Slot); ts != nil && *ts != 0 {
			c.clockTime = *ts
		}
	}
}

// flattenSealLocked flattens txSlots[startIdx:] + bankEndAccounts into compact
// slices, stamps monotonic WriteVersions, detaches any deferred arena slices,
// and computes acctApproxBytes in a single cache-hot pass. Caller must hold
// c.bankEndMu.
func (c *feedBlockCapture) flattenSealLocked(startIdx int) ([]feed.TxEvent, []feed.AccountEvent, uint64) {
	txCount := 0
	acctCount := len(c.bankEndAccounts)
	for i := startIdx; i < len(c.txSlots); i++ {
		sl := &c.txSlots[i]
		if sl.txRecorded {
			txCount++
		}
		acctCount += len(sl.accounts)
	}
	var txs []feed.TxEvent
	if txCount > 0 {
		txs = make([]feed.TxEvent, 0, txCount)
	}
	var accts []feed.AccountEvent
	var seq, prefix uint64
	if acctCount > 0 {
		accts = make([]feed.AccountEvent, acctCount)
		if c.historyMode {
			end := c.localWriteSeq.Add(uint64(acctCount))
			seq = end - uint64(acctCount) + 1
			prefix = c.bank.Slot << 20
		} else {
			end := feedWriteVersion.Add(uint64(acctCount))
			seq = end - uint64(acctCount) + 1
			prefix = uint64(1) << 62
		}
	}

	dst := 0
	var acctBytes uint64
	var prevWV uint64
	allMonotonic := true
	copyAccts := func(src []feed.AccountEvent) {
		for j := range src {
			ev := src[j]
			if ev.WriteVersion == 0 {
				ev.WriteVersion = prefix | seq
				seq++
			}
			if dst > 0 && ev.WriteVersion < prevWV {
				allMonotonic = false
			}
			prevWV = ev.WriteVersion
			acctBytes += 208 + uint64(len(ev.Data))
			accts[dst] = ev
			dst++
		}
	}
	for i := startIdx; i < len(c.txSlots); i++ {
		sl := &c.txSlots[i]
		if sl.txRecorded {
			txs = append(txs, sl.toFeedTxEvent(c.bank))
		}
		if len(sl.accounts) > 0 {
			copyAccts(sl.accounts)
		}
	}
	if len(c.bankEndAccounts) > 0 {
		copyAccts(c.bankEndAccounts)
		c.bankEndAccounts = nil
	}
	c.detachArenaSlices(accts)
	if !allMonotonic {
		sortAccountEventsByWriteVersion(accts)
	}
	return txs, accts, acctBytes
}

// preSealOwned runs off the replay thread in parallel with CalculateBankHash
// once all transactions have executed and modifiedAccts is immutable. It
// captures bank-end accounts, flattens txSlots + accounts, assigns write
// versions, returns txSlots to the pool, and pre-builds Entries so seal() is
// O(1) after consensus verification.
func (c *feedBlockCapture) preSealOwned(block *b.Block, modifiedAccts []*accounts.Account) {
	if c == nil || block == nil {
		return
	}
	c.recordBankEndAccountsInternal(modifiedAccts, true)

	c.bankEndMu.Lock()
	if c.preSealed {
		c.bankEndMu.Unlock()
		return
	}
	startIdx := 0
	if c.streaming {
		startIdx = c.flushedTx
	}
	txs, accts, preAcctBytes := c.flattenSealLocked(startIdx)
	if c.txSlotsPooled && len(c.txSlots) > 0 {
		slots := c.txSlots
		c.txSlots = nil
		c.txSlotsPooled = false
		releaseFeedTxSlots(slots)
	}
	var entries []feed.EntryEvent
	if c.union.HasEntryInterest() && len(block.Entries) > 0 {
		entries = buildFeedEntries(c.bank, block)
	}
	c.preTxs = txs
	c.preAccts = accts
	c.preAcctBytes = preAcctBytes
	c.preEntries = entries
	c.preSealed = true
	c.bankEndMu.Unlock()
}

func (c *feedBlockCapture) seal(block *b.Block, view *bankview.View) *feed.CapturedBank {
	if c == nil || block == nil {
		return nil
	}
	var txs []feed.TxEvent
	var accts []feed.AccountEvent
	var entries []feed.EntryEvent
	var totalModified uint64
	var acctApproxBytes uint64

	c.bankEndMu.Lock()
	totalModified = c.totalModifiedAccounts
	if c.preSealed {
		txs = c.preTxs
		accts = c.preAccts
		acctApproxBytes = c.preAcctBytes
		entries = c.preEntries
		c.preTxs = nil
		c.preAccts = nil
		c.preEntries = nil
		c.bankEndMu.Unlock()
	} else {
		startIdx := 0
		if c.streaming {
			startIdx = c.flushedTx
		}
		txs, accts, acctApproxBytes = c.flattenSealLocked(startIdx)
		c.bankEndMu.Unlock()

		if c.txSlotsPooled && len(c.txSlots) > 0 {
			slots := c.txSlots
			c.txSlots = nil
			c.txSlotsPooled = false
			releaseFeedTxSlots(slots)
		}
		if c.union.HasEntryInterest() && len(block.Entries) > 0 {
			entries = buildFeedEntries(c.bank, block)
		}
	}

	if c.mintCache != nil {
		mc := c.mintCache
		c.mintCache = nil
		releaseFeedMintCache(mc)
	}
	var meta *feed.BlockMeta
	if c.union.HasBlockMetaInterest() {
		meta = buildFeedBlockMeta(c.bank, block, c.clockTime, totalModified)
	}

	cb := &feed.CapturedBank{
		Bank:               c.bank,
		Parent:             block.ParentSlot,
		Blockhash:          solana.Hash(block.Blockhash),
		ParentBlockhash:    solana.Hash(block.LastBlockhash),
		BlockID:            solana.Hash(block.AlpenglowBlockID),
		HasBlockID:         block.HasAlpenglowBlockID,
		ParentBlockID:      solana.Hash(block.AlpenglowParentBlockID),
		HasParentBlockID:   block.HasAlpenglowParentBlockID,
		Meta:               meta,
		Entries:            entries,
		Txs:                txs,
		Accounts:           accts,
		View:               view,
		Union:              c.union,
		ApproxBytes:        c.totalChargedBytes() + uint64(len(entries))*80,
		AccountApproxBytes: acctApproxBytes,
	}
	if c.overflow.Load() {
		cb.Incomplete = true
		cb.IncompleteReason = "per-bank capture byte budget exceeded"
	}
	return cb
}

func (sl *feedTxSlot) toFeedTxEvent(bank feed.BankID) feed.TxEvent {
	ev := feed.TxEvent{
		Bank:            bank,
		Index:           uint32(sl.txIndex),
		Signature:       sl.sig,
		Tx:              sl.tx,
		Loaded:          sl.loaded,
		IsVote:          sl.isVote,
		Err:             sl.errBytes,
		Fee:             sl.fee,
		ComputeUnits:    sl.computeUnits,
		CostUnits:       sl.costUnits,
		HasCostUnits:    sl.hasCostUnits,
		PreBalances:     sl.preBalances,
		PostBalances:    sl.postBalances,
		HasFullMetadata: sl.hasFullMeta,
	}
	if sl.hasFullMeta {
		ev.LogMessages = sl.logs
		ev.InnerInstructions = sl.inner
		ev.PreTokenBalances = sl.preTokenBalances
		ev.PostTokenBalances = sl.postTokenBalances
		ev.ReturnData = sl.returnData
	}
	return ev
}

func sortAccountEventsByWriteVersion(accts []feed.AccountEvent) {
	if len(accts) <= 1 {
		return
	}
	for i := 1; i < len(accts); i++ {
		if accts[i].WriteVersion < accts[i-1].WriteVersion {
			slices.SortFunc(accts, func(a, b feed.AccountEvent) int {
				return cmp.Compare(a.WriteVersion, b.WriteVersion)
			})
			return
		}
	}
}

func buildFeedEntries(bank feed.BankID, block *b.Block) []feed.EntryEvent {
	if block == nil || len(block.Entries) == 0 {
		return nil
	}
	out := make([]feed.EntryEvent, 0, len(block.Entries))
	var startIdx uint64
	for i, e := range block.Entries {
		if e == nil {
			continue
		}
		txCount := uint64(len(e.Indices))
		entryStart := startIdx
		if txCount > 0 {
			entryStart = e.Indices[0]
		}
		out = append(out, feed.EntryEvent{
			Bank:                     bank,
			Index:                    uint64(i),
			NumHashes:                e.NumHashes,
			Hash:                     solana.HashFromBytes(e.Hash),
			ExecutedTransactionCount: txCount,
			StartingTransactionIndex: entryStart,
		})
		startIdx += txCount
	}
	return out
}

func buildFeedBlockMeta(bank feed.BankID, block *b.Block, clockTime int64, updatedAccountCount uint64) *feed.BlockMeta {
	blockTime := block.UnixTimestamp
	if blockTime == 0 {
		if ts, errOk, err := alpenglowFooterUnixTimestamp(block); err == nil && errOk {
			blockTime = ts
		}
	}
	if blockTime == 0 {
		blockTime = clockTime
	}
	var rewards []feed.Reward
	if len(block.Rewards) > 0 {
		rewards = make([]feed.Reward, len(block.Rewards))
		for i, r := range block.Rewards {
			rewards[i] = feed.Reward{
				Pubkey:      r.Pubkey,
				Lamports:    r.Lamports,
				PostBalance: r.PostBalance,
				RewardType:  string(r.RewardType),
				Commission:  formatCommission(r),
			}
		}
	}
	var numParts *uint64
	if block.NumRewardPartitions != ^uint64(0) && block.NumRewardPartitions > 0 {
		v := block.NumRewardPartitions
		numParts = &v
	}
	return &feed.BlockMeta{
		Bank:                bank,
		Parent:              block.ParentSlot,
		Blockhash:           solana.Hash(block.Blockhash),
		ParentBlockhash:     solana.Hash(block.LastBlockhash),
		BlockHeight:         block.BlockHeight,
		BlockTime:           blockTime,
		TxCount:             uint64(len(block.Transactions)),
		EntriesCount:        uint64(len(block.Entries)),
		UpdatedAccountCount: updatedAccountCount,
		Rewards:             rewards,
		NumRewardPartitions: numParts,
	}
}

func formatCommission(r rpc.BlockReward) string {
	if r.Commission == nil {
		return ""
	}
	return strconv.Itoa(int(*r.Commission))
}

// feedCaptures buffers finished bank captures keyed by *sealevel.SlotCtx
// until the replay loop verifies consensus OnReplayResult.
var feedCaptures = newFeedCaptureStore()

// producerFeedCaptures holds open captures on locally forged producer WorkingBanks
// until CommitLeaderSlot / adoptLocalLeaderBlock or abort.
var producerFeedCaptures = newFeedCaptureStore()

type feedCaptureStore struct {
	mu     sync.Mutex
	byBank map[*sealevel.SlotCtx]*feedBlockCapture
}

func newFeedCaptureStore() *feedCaptureStore {
	return &feedCaptureStore{byBank: make(map[*sealevel.SlotCtx]*feedBlockCapture)}
}

func (s *feedCaptureStore) put(slotCtx *sealevel.SlotCtx, c *feedBlockCapture) {
	if slotCtx == nil || c == nil {
		return
	}
	s.mu.Lock()
	s.byBank[slotCtx] = c
	s.mu.Unlock()
}

func (s *feedCaptureStore) get(slotCtx *sealevel.SlotCtx) *feedBlockCapture {
	if slotCtx == nil {
		return nil
	}
	s.mu.Lock()
	c := s.byBank[slotCtx]
	s.mu.Unlock()
	return c
}

// take removes and returns slotCtx's capture, and drops any stale captures at
// or below slotCtx.Slot (e.g. unreferenced speculative banks).
func (s *feedCaptureStore) take(slotCtx *sealevel.SlotCtx) *feedBlockCapture {
	if slotCtx == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.byBank[slotCtx]
	for bank := range s.byBank {
		if bank.Slot <= slotCtx.Slot {
			delete(s.byBank, bank)
		}
	}
	return out
}

func (s *feedCaptureStore) delete(slotCtx *sealevel.SlotCtx) {
	if slotCtx == nil {
		return
	}
	s.mu.Lock()
	delete(s.byBank, slotCtx)
	s.mu.Unlock()
}

func (s *feedCaptureStore) reset() {
	s.mu.Lock()
	s.byBank = make(map[*sealevel.SlotCtx]*feedBlockCapture)
	s.mu.Unlock()
}

// OpenProducerFeedCapture opens a feed capture for a local producer WorkingBank.
// Producer commits emit lean transaction events (without full metadata capture),
// so fullTxMeta and the pooled mint cache are explicitly disabled here.
func OpenProducerFeedCapture(slotCtx *sealevel.SlotCtx, parentSlot uint64) {
	if slotCtx == nil || slotCtx.PrivateReplay {
		return
	}
	if c := openFeedBlockCapture(slotCtx.Slot, parentSlot, 0); c != nil {
		if c.mintCache != nil {
			releaseFeedMintCache(c.mintCache)
			c.mintCache = nil
		}
		c.fullTxMeta = false
		producerFeedCaptures.put(slotCtx, c)
	}
}

// DiscardProducerFeedCapture drops any unpublished capture for an aborted producer bank.
func DiscardProducerFeedCapture(slotCtx *sealevel.SlotCtx) {
	producerFeedCaptures.delete(slotCtx)
}

// SealFeedCapture finalizes any buffered producer feed capture for this commit.
func (c LocalLeaderCommit) SealFeedCapture(block *b.Block, view *bankview.View) *feed.CapturedBank {
	if c.feedCapture == nil {
		return nil
	}
	if c.SlotCtx != nil {
		c.feedCapture.recordBankEndAccounts(collectAdoptAccounts(c.SlotCtx, block))
		c.feedCapture.captureClockTime(c.SlotCtx)
	}
	return c.feedCapture.seal(block, view)
}
