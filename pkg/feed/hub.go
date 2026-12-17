package feed

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
	"github.com/gammazero/deque"
)

const (
	maxControlQueueEntries = 65_536
	maxGraceEntries        = 1024
	maxGracePerTenant      = 8
	maxFirstShredSeen      = 8192
)

type controlKind uint8

const (
	ctrlNotarize controlKind = iota
	ctrlConfirmThrough
	ctrlFinalize
	ctrlDurable
	ctrlAbandon
	ctrlAbandonBank
	ctrlReset
)

type controlEvent struct {
	kind    controlKind
	slot    uint64
	bank    BankID
	blockID solana.Hash
	reason  string
}

type captureKind uint8

const (
	capBank captureKind = iota
	capStreamOpen
	capStreamDelta
)

type captureMsg struct {
	kind   captureKind
	bank   *CapturedBank
	delta  *CapturedDelta
	bankID BankID
	parent uint64
	union  *UnionFilter
}

type gapEvent struct {
	bank   BankID
	reason string
}

const (
	// coldHotWindow keeps the newest retained banks uncompressed in RAM for
	// immediate hot-window commitment advances and recent from_slot resumes.
	// When only Processed subscribers are active (already delivered on seal),
	// coldHotWindowProcessed keeps just 2 banks hot and compacts the rest
	// asynchronously into pointer-free S2 blobs to slash RSS and GC mark work.
	coldHotWindow          = 8
	coldHotWindowProcessed = 2
	coldMinAccountBytes    = 32 << 10
)

type coldCompactJob struct {
	bank      BankID
	epoch     uint64
	accts     []AccountEvent
	txs       []TxEvent
	acctBytes uint64
	txBytes   uint64
}

type coldCompactResult struct {
	bank      BankID
	epoch     uint64
	acctBlob  []byte
	txBlob    []byte
	acctBytes uint64
	txBytes   uint64
	failed    bool
}

type retainedBank struct {
	captured         *CapturedBank
	coldAccounts     []byte
	coldTxs          []byte
	coldCompacting   bool
	coldFailed       bool
	acctApproxBytes  uint64
	txApproxBytes    uint64
	extraUnions      []*UnionFilter
	minUnionGen      uint64
	maxUnionGen      uint64
	skipSubs         map[*Subscription]struct{}
	highestLevel     bankview.Level
	reachedNotarized bool
	reachedFinalized bool
	reachedDurable   bool
	dead             bool
	deadReason       string
	approxBytes      uint64
}

// bankForBuild returns a CapturedBank with Accounts and Txs populated, lazily
// inflating coldAccounts/coldTxs when this bank was compacted. Never mutates
// rb.captured in place.
func (rb *retainedBank) bankForBuild() (*CapturedBank, error) {
	if len(rb.coldAccounts) == 0 && len(rb.coldTxs) == 0 {
		return rb.captured, nil
	}
	cp := *rb.captured
	if len(rb.coldAccounts) > 0 {
		accts, err := decodeColdAccounts(rb.coldAccounts)
		if err != nil {
			return nil, err
		}
		cp.Accounts = accts
	}
	if len(rb.coldTxs) > 0 {
		txs, err := decodeColdTxs(rb.coldTxs)
		if err != nil {
			return nil, err
		}
		cp.Txs = txs
	}
	return &cp, nil
}

func computeUnionGenRange(base *UnionFilter, extras []*UnionFilter) (minGen, maxGen uint64) {
	if base == nil {
		return 0, 0
	}
	minGen = base.Gen()
	maxGen = minGen
	if minGen == 0 {
		return 0, 0
	}
	for _, u := range extras {
		if u == nil {
			return 0, 0
		}
		g := u.Gen()
		if g < minGen {
			minGen = g
		}
		if g > maxGen {
			maxGen = g
		}
	}
	return minGen, maxGen
}

func coversUnion(base *UnionFilter, extras []*UnionFilter, parts map[string]Filter) bool {
	if base == nil || !base.Covers(parts) {
		return false
	}
	prev := base
	for _, u := range extras {
		if u == prev || u == base {
			continue
		}
		if u == nil || !u.Covers(parts) {
			return false
		}
		prev = u
	}
	return true
}

func (rb *retainedBank) covers(parts map[string]Filter) bool {
	return coversUnion(rb.captured.Union, rb.extraUnions, parts)
}

type streamingState struct {
	captured   *CapturedBank
	unions     []*UnionFilter
	streamedTo map[*Subscription]struct{}
	skipStream map[*Subscription]struct{}
	skipBank   map[*Subscription]struct{}
	dead       bool
	bytes      uint64
}

func (ss *streamingState) covers(parts map[string]Filter) bool {
	return coversUnion(ss.captured.Union, ss.unions, parts)
}

type subQueueItem struct {
	batch *Batch
	bytes uint64
}

// Subscription delivers ordered *Batch updates to an in-process Go consumer or
// the gRPC adapter.
type Subscription struct {
	hub *Hub
	id  string
	ch  chan *Batch

	mu          sync.Mutex
	queue       deque.Deque[subQueueItem]
	queuedByte  uint64
	maxBytes    uint64
	lastBank    BankID
	pumpSending bool
	draining    bool
	closed      bool
	err         error
	notifyCh    chan struct{}
	doneCh      chan struct{}
	pumpDone    chan struct{}
}

// C returns the channel receiving batches. It is closed when the subscription
// ends; call Err() afterward to check why it ended.
func (s *Subscription) C() <-chan *Batch {
	return s.ch
}

// Err returns the terminal error (nil on normal Close/ctx cancellation, or
// ErrSlowConsumer, ErrGap, ErrOutOfRange, ErrHubClosed).
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close terminates the subscription cleanly.
func (s *Subscription) Close() {
	s.hub.unsubscribe(s)
	s.finish(nil)
}

func (s *Subscription) finish(err error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	if err != nil {
		s.err = err
	}
	s.queue.Clear()
	s.queuedByte = 0
	close(s.doneCh)
	s.mu.Unlock()
}

func (s *Subscription) finishDrain(err error) {
	s.mu.Lock()
	if s.closed || s.draining {
		s.mu.Unlock()
		return
	}
	s.draining = true
	if err != nil && s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

func (s *Subscription) enqueue(b *Batch) bool {
	s.mu.Lock()
	if s.closed || s.draining {
		s.mu.Unlock()
		return false
	}
	// Fast direct-handoff path: when the consumer is already blocked on <-s.ch
	// and nothing is queued ahead, deliver straight onto the unbuffered channel
	// without waking runPump, touching deque, or scanning estimateBatchBytes.
	// Safe with close(s.ch) because s.closed cannot become true while s.mu is held.
	if s.queue.Len() == 0 && !s.pumpSending {
		select {
		case s.ch <- b:
			if b.Slot.Status != SlotFirstShredReceived && b.Slot.Status != SlotCompleted {
				s.lastBank = b.Bank
			}
			s.mu.Unlock()
			return true
		default:
		}
	}
	s.mu.Unlock()

	bytes := estimateBatchBytes(b)
	s.mu.Lock()
	if s.closed || s.draining {
		s.mu.Unlock()
		return false
	}
	if s.queuedByte+bytes > s.maxBytes && s.queue.Len() > 0 {
		last := s.lastBank
		s.mu.Unlock()
		s.finish(&SlowConsumerError{LastBank: last})
		return false
	}
	s.queue.PushBack(subQueueItem{batch: b, bytes: bytes})
	s.queuedByte += bytes
	s.mu.Unlock()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	return true
}

func (s *Subscription) lastDeliveredBank() BankID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastBank
}

func (s *Subscription) runPump() {
	defer close(s.pumpDone)
	defer close(s.ch)
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		if s.queue.Len() == 0 {
			if s.draining {
				s.closed = true
				close(s.doneCh)
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
			select {
			case <-s.notifyCh:
			case <-s.doneCh:
				return
			}
			continue
		}
		item := s.queue.PopFront()
		s.queuedByte -= item.bytes
		s.pumpSending = true
		s.mu.Unlock()

		select {
		case s.ch <- item.batch:
			s.mu.Lock()
			s.pumpSending = false
			if item.batch.Slot.Status != SlotFirstShredReceived && item.batch.Slot.Status != SlotCompleted {
				s.lastBank = item.batch.Bank
			}
			s.mu.Unlock()
		case <-s.doneCh:
			s.mu.Lock()
			s.pumpSending = false
			s.mu.Unlock()
			return
		}
	}
}

func estimateTxEventBytes(ev *TxEvent) uint64 {
	total := uint64(256) + uint64(len(ev.PreBalances)+len(ev.PostBalances))*8 + uint64(len(ev.Err))
	if ev.HasFullMetadata {
		total += uint64(len(ev.LogMessages)) * 48
		for _, line := range ev.LogMessages {
			total += uint64(len(line))
		}
		for i := range ev.InnerInstructions {
			grp := &ev.InnerInstructions[i]
			total += 32 + uint64(len(grp.Instructions))*64
			for j := range grp.Instructions {
				ix := &grp.Instructions[j]
				total += uint64(len(ix.Accounts) + len(ix.Data))
			}
		}
		total += uint64(len(ev.PreTokenBalances)+len(ev.PostTokenBalances)) * 128
		if ev.ReturnData != nil {
			total += 64 + uint64(len(ev.ReturnData.Data))
		}
	}
	return total
}

func estimateBatchBytes(b *Batch) uint64 {
	if b == nil {
		return 64
	}
	if b.ApproxBytes > 0 {
		return b.ApproxBytes
	}
	total := uint64(256)
	for i := range b.Accounts {
		total += 160 + uint64(len(b.Accounts[i].Data))
	}
	for i := range b.Txs {
		total += estimateTxEventBytes(&b.Txs[i])
	}
	total += uint64(len(b.Entries)) * 80
	if b.Meta != nil {
		total += 256 + uint64(len(b.Meta.Rewards))*64
	}
	for i := range b.BlockUpdates {
		bu := &b.BlockUpdates[i]
		total += 256 + uint64(len(bu.Entries))*80
		for j := range bu.Accounts {
			total += 160 + uint64(len(bu.Accounts[j].Data))
		}
		for j := range bu.Txs {
			total += estimateTxEventBytes(&bu.Txs[j])
		}
	}
	return total
}

type subscriberEntry struct {
	sub                 *Subscription
	id                  string
	opts                Options
	compiled            *compiledSub
	prevCompiled        *compiledSub
	coveredSinceGen     uint64
	prevCoveredSinceGen uint64
	seen                map[BankID]struct{}
	ctx                 context.Context
	bufferingHistory    bool
	histQueue           []*Batch
	histQueueBytes      uint64
	histGapMinSlot      uint64
	completedSlots      map[uint64]struct{}
	completedOrder      deque.Deque[uint64]
}

func (e *subscriberEntry) markSlotCompleted(slot uint64) {
	if e.completedSlots == nil {
		e.completedSlots = make(map[uint64]struct{}, 64)
	}
	if _, exists := e.completedSlots[slot]; exists {
		return
	}
	e.completedSlots[slot] = struct{}{}
	e.completedOrder.PushBack(slot)
	if e.completedOrder.Len() > maxFirstShredSeen {
		delete(e.completedSlots, e.completedOrder.PopFront())
	}
}

func (e *subscriberEntry) hasCompletedSlot(slot uint64) bool {
	if len(e.completedSlots) == 0 {
		return false
	}
	_, ok := e.completedSlots[slot]
	return ok
}

func (e *subscriberEntry) pruneCompletedThrough(slot uint64) {
	if len(e.completedSlots) == 0 {
		return
	}
	delete(e.completedSlots, slot)
	for e.completedOrder.Len() > 0 && e.completedOrder.Front() <= slot {
		delete(e.completedSlots, e.completedOrder.PopFront())
	}
}

func (e *subscriberEntry) selectCompiled(covers func(map[string]Filter) bool) *compiledSub {
	if covers(e.compiled.parts) {
		return e.compiled
	}
	if e.prevCompiled != nil && covers(e.prevCompiled.parts) {
		return e.prevCompiled
	}
	return nil
}

// selectCompiledForBank uses O(1) union-generation comparison whenever the
// bank was captured at or after this subscriber's compiled filter entered the
// active union, falling back to full UnionFilter.Covers only for older or
// transition-spanning banks.
func (e *subscriberEntry) selectCompiledForBank(rb *retainedBank) *compiledSub {
	if rb.minUnionGen > 0 {
		if e.coveredSinceGen > 0 && rb.minUnionGen >= e.coveredSinceGen {
			return e.compiled
		}
		if e.prevCompiled != nil && e.prevCoveredSinceGen > 0 &&
			rb.minUnionGen >= e.prevCoveredSinceGen &&
			rb.maxUnionGen > 0 && rb.maxUnionGen < e.coveredSinceGen {
			if rb.covers(e.compiled.parts) {
				return e.compiled
			}
			return e.prevCompiled
		}
	}
	return e.selectCompiled(rb.covers)
}

type graceLease struct {
	parts   map[string]Filter
	expires time.Time
}

type subscribeReq struct {
	ctx      context.Context
	id       string
	opts     Options
	parts    map[string]Filter
	compiled *compiledSub
	reply    chan subscribeResp
}

type subscribeResp struct {
	sub                 *Subscription
	err                 error
	needHistory         bool
	hasLive             bool
	liveMinSlot         uint64
	liveBridgeParent    uint64
	hasLiveBridgeParent bool
	histProvider        HistoryProvider
	entryUnion          *UnionFilter
	compiled            *compiledSub
}

type histFinishReq struct {
	sub     *Subscription
	lastEnd uint64
	err     error
}

type updateFilterReq struct {
	sub      *Subscription
	parts    map[string]Filter
	compiled *compiledSub
	reply    chan error
}

type unsubReq struct {
	sub *Subscription
}

type firstAvailInfo struct {
	firstLive    uint64
	hasLive      bool
	hasGapBefore bool
}

type firstAvailReq struct {
	reply chan firstAvailInfo
}

// Metrics reports atomic feed counters without acquiring dispatcher locks.
type Metrics struct {
	CapturesAccepted       atomic.Uint64
	CapturesDropped        atomic.Uint64
	ControlEvents          atomic.Uint64
	ActiveSubscribers      atomic.Int64
	UnionKeys              atomic.Int64
	SlowDisconnects        atomic.Uint64
	GapDisconnects         atomic.Uint64
	OutOfRangeRejects      atomic.Uint64
	Resets                 atomic.Uint64
	FilterUpdates          atomic.Uint64
	FilterUpdatesCoalesced atomic.Uint64
	WireCacheHits          atomic.Uint64
	WireCacheMisses        atomic.Uint64
	RetainedBanks          atomic.Int64
	RetainedBytes          atomic.Uint64
	LastProcessedSlot      atomic.Uint64
	LastFinalizedSlot      atomic.Uint64
	LastDurableSlot        atomic.Uint64
	LastDispatchLagNanos   atomic.Int64
}

// MetricsSnapshot is a plain-value snapshot of Metrics suitable for JSON,
// Prometheus, or periodic status logging.
type MetricsSnapshot struct {
	CapturesAccepted       uint64 `json:"captures_accepted"`
	CapturesDropped        uint64 `json:"captures_dropped"`
	ControlEvents          uint64 `json:"control_events"`
	ActiveSubscribers      int64  `json:"active_subscribers"`
	UnionKeys              int64  `json:"union_keys"`
	SlowDisconnects        uint64 `json:"slow_disconnects"`
	GapDisconnects         uint64 `json:"gap_disconnects"`
	OutOfRangeRejects      uint64 `json:"out_of_range_rejects"`
	Resets                 uint64 `json:"resets"`
	FilterUpdates          uint64 `json:"filter_updates"`
	FilterUpdatesCoalesced uint64 `json:"filter_updates_coalesced"`
	WireCacheHits          uint64 `json:"wire_cache_hits"`
	WireCacheMisses        uint64 `json:"wire_cache_misses"`
	RetainedBanks          int64  `json:"retained_banks"`
	RetainedBytes          uint64 `json:"retained_bytes"`
	LastProcessedSlot      uint64 `json:"last_processed_slot"`
	LastFinalizedSlot      uint64 `json:"last_finalized_slot"`
	LastDurableSlot        uint64 `json:"last_durable_slot"`
	LastDispatchLagNanos   int64  `json:"last_dispatch_lag_nanos"`
}

// Snapshot returns a point-in-time copy of all atomic feed metrics.
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	return MetricsSnapshot{
		CapturesAccepted:       m.CapturesAccepted.Load(),
		CapturesDropped:        m.CapturesDropped.Load(),
		ControlEvents:          m.ControlEvents.Load(),
		ActiveSubscribers:      m.ActiveSubscribers.Load(),
		UnionKeys:              m.UnionKeys.Load(),
		SlowDisconnects:        m.SlowDisconnects.Load(),
		GapDisconnects:         m.GapDisconnects.Load(),
		OutOfRangeRejects:      m.OutOfRangeRejects.Load(),
		Resets:                 m.Resets.Load(),
		FilterUpdates:          m.FilterUpdates.Load(),
		FilterUpdatesCoalesced: m.FilterUpdatesCoalesced.Load(),
		WireCacheHits:          m.WireCacheHits.Load(),
		WireCacheMisses:        m.WireCacheMisses.Load(),
		RetainedBanks:          m.RetainedBanks.Load(),
		RetainedBytes:          m.RetainedBytes.Load(),
		LastProcessedSlot:      m.LastProcessedSlot.Load(),
		LastFinalizedSlot:      m.LastFinalizedSlot.Load(),
		LastDurableSlot:        m.LastDurableSlot.Load(),
		LastDispatchLagNanos:   m.LastDispatchLagNanos.Load(),
	}
}

// Hub owns the single dispatcher goroutine, union filter, retained resume
// window, and subscriber delivery queues.
type Hub struct {
	cfg     Config
	metrics Metrics

	union     atomic.Pointer[UnionFilter]
	unionGen  atomic.Uint64
	captureCh chan captureMsg

	gapMu     sync.Mutex
	gaps      []gapEvent
	gapWakeCh chan struct{}

	ctrlMu       sync.Mutex
	ctrlQueue    []controlEvent
	ctrlOverflow bool
	ctrlWakeCh   chan struct{}

	subReqCh         chan subscribeReq
	updateReqCh      chan updateFilterReq
	unsubReqCh       chan unsubReq
	histFinishReqCh  chan histFinishReq
	firstAvailReqCh  chan firstAvailReq
	firstShredCh     chan uint64
	slotCompletedCh  chan slotCompletedMsg
	coldCompactCh    chan coldCompactJob
	coldDoneCh       chan coldCompactResult
	coldWg           sync.WaitGroup
	hasFirstShredSub atomic.Bool

	historyMu sync.RWMutex
	history   HistoryProvider
	histWg    sync.WaitGroup

	ctx               context.Context
	cancel            context.CancelFunc
	doneCh            chan struct{}
	closeDrainTimeout atomic.Int64

	// Dispatcher-owned mutable state:
	subs                    map[*Subscription]*subscriberEntry
	router                  *hubRouter
	routerScratch           routerScratch
	grace                   map[string]graceLease
	retained                []*retainedBank
	retainedBytes           uint64
	pendingCompactAcctBytes uint64
	compactEpoch            uint64
	streaming               map[BankID]*streamingState
	streamingBytes          uint64
	firstServableSlot       uint64
	hasServableRange        bool
	lastGapBank             BankID
	hasGapBefore            bool
	lastFinalizedSlot       uint64
	notarizationSeen        bool
	firstShredSeen          map[uint64]struct{}
	firstShredOrder         deque.Deque[uint64]
	slotCompletedSeen       map[uint64]struct{}
	slotCompletedOrder      deque.Deque[uint64]
}

type slotCompletedMsg struct {
	slot   uint64
	parent uint64
}

// NewHub creates and starts a Hub with the provided Config.
func NewHub(cfg Config) *Hub {
	cfg = cfg.normalized()
	ctx, cancel := context.WithCancel(context.Background())
	h := &Hub{
		cfg:               cfg,
		captureCh:         make(chan captureMsg, cfg.CaptureQueueBlocks),
		gapWakeCh:         make(chan struct{}, 1),
		ctrlWakeCh:        make(chan struct{}, 1),
		subReqCh:          make(chan subscribeReq, 64),
		updateReqCh:       make(chan updateFilterReq, 64),
		unsubReqCh:        make(chan unsubReq, 64),
		histFinishReqCh:   make(chan histFinishReq),
		firstAvailReqCh:   make(chan firstAvailReq),
		firstShredCh:      make(chan uint64, 4096),
		slotCompletedCh:   make(chan slotCompletedMsg, 4096),
		coldCompactCh:     make(chan coldCompactJob, 64),
		coldDoneCh:        make(chan coldCompactResult, 64),
		ctx:               ctx,
		cancel:            cancel,
		doneCh:            make(chan struct{}),
		subs:              make(map[*Subscription]*subscriberEntry),
		grace:             make(map[string]graceLease),
		streaming:         make(map[BankID]*streamingState),
		firstShredSeen:    make(map[uint64]struct{}),
		slotCompletedSeen: make(map[uint64]struct{}),
	}
	h.coldWg.Add(1)
	go h.runColdCompactor()
	go h.runDispatcher()
	return h
}

// FirstAvailableSlot returns the earliest replayable slot currently available
// across history storage (if configured and contiguous) and the live hub window.
func (h *Hub) FirstAvailableSlot(ctx context.Context) (uint64, bool, error) {
	if h == nil {
		return 0, false, ErrHubClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req := firstAvailReq{reply: make(chan firstAvailInfo, 1)}
	select {
	case h.firstAvailReqCh <- req:
	case <-h.ctx.Done():
		return 0, false, ErrHubClosed
	case <-h.doneCh:
		return 0, false, ErrHubClosed
	case <-ctx.Done():
		return 0, false, ctx.Err()
	}
	var info firstAvailInfo
	select {
	case info = <-req.reply:
	case <-h.ctx.Done():
		return 0, false, ErrHubClosed
	case <-h.doneCh:
		return 0, false, ErrHubClosed
	case <-ctx.Done():
		return 0, false, ctx.Err()
	}
	if h.cfg.HistoryResume && !info.hasGapBefore {
		if hp := h.HistoryProvider(); hp != nil {
			firstHist, _, ok, err := hp.Range(ctx)
			if err != nil {
				return 0, false, err
			}
			if ok {
				if info.hasLive && info.firstLive < firstHist {
					return info.firstLive, true, nil
				}
				return firstHist, true, nil
			}
		}
	}
	if info.hasLive {
		return info.firstLive, true, nil
	}
	return 0, false, nil
}

// Config returns the hub's normalized Config.
func (h *Hub) Config() Config {
	return h.cfg
}

// SetHistoryProvider configures the persistent history replay backend.
func (h *Hub) SetHistoryProvider(p HistoryProvider) {
	if h == nil {
		return
	}
	h.historyMu.Lock()
	h.history = p
	h.historyMu.Unlock()
}

// HistoryProvider returns the configured persistent history provider, if any.
func (h *Hub) HistoryProvider() HistoryProvider {
	if h == nil {
		return nil
	}
	h.historyMu.RLock()
	p := h.history
	h.historyMu.RUnlock()
	return p
}

// Metrics returns a snapshot pointer to the hub's atomic metrics.
func (h *Hub) Metrics() *Metrics {
	return &h.metrics
}

// UnionFilter returns the active compiled union filter, or nil when there are
// no subscribers and no grace-retained interest. Replay loads this atomically.
func (h *Hub) UnionFilter() *UnionFilter {
	if h == nil {
		return nil
	}
	return h.union.Load()
}

// Close shuts down the hub and terminates all active subscriptions immediately.
func (h *Hub) Close() {
	if h == nil {
		return
	}
	h.cancel()
	<-h.doneCh
	h.coldWg.Wait()
	h.histWg.Wait()
}

// CloseGraceful shuts down the hub after draining already-queued captures and
// allowing active subscribers up to timeout to read their already-enqueued
// batches before closing their channels with ErrHubClosed.
func (h *Hub) CloseGraceful(timeout time.Duration) {
	if h == nil {
		return
	}
	if timeout > 0 {
		h.closeDrainTimeout.CompareAndSwap(0, int64(timeout))
	}
	h.Close()
}

func (h *Hub) runColdCompactor() {
	defer h.coldWg.Done()
	var sc coldAccountScratch
	for {
		select {
		case <-h.ctx.Done():
			return
		case job := <-h.compactCh():
			var acctBlob, txBlob []byte
			failed := false
			if len(job.accts) > 0 {
				acctBlob = sc.encode(job.accts)
				if len(acctBlob) == 0 {
					failed = true
				}
			}
			if !failed && len(job.txs) > 0 {
				txBlob = sc.encodeTxs(job.txs)
				if len(txBlob) == 0 {
					failed = true
				}
			}
			res := coldCompactResult{
				bank:      job.bank,
				epoch:     job.epoch,
				acctBlob:  acctBlob,
				txBlob:    txBlob,
				acctBytes: job.acctBytes,
				txBytes:   job.txBytes,
				failed:    failed || (len(acctBlob) == 0 && len(txBlob) == 0),
			}
			select {
			case h.coldDoneCh <- res:
			case <-h.ctx.Done():
				return
			}
		}
	}
}

func (h *Hub) compactCh() <-chan coldCompactJob {
	return h.coldCompactCh
}

func (h *Hub) drainColdResults() {
	for {
		select {
		case res := <-h.coldDoneCh:
			h.handleColdCompactResult(res)
		default:
			return
		}
	}
}

func (h *Hub) handleColdCompactResult(res coldCompactResult) {
	if res.epoch != h.compactEpoch {
		return
	}
	if res.acctBytes > 0 {
		if h.pendingCompactAcctBytes >= res.acctBytes {
			h.pendingCompactAcctBytes -= res.acctBytes
		} else {
			h.pendingCompactAcctBytes = 0
		}
	}
	for _, rb := range h.retained {
		if rb.captured.Bank != res.bank {
			continue
		}
		rb.coldCompacting = false
		if res.failed {
			rb.coldFailed = true
			return
		}
		if rb.dead {
			return
		}
		compactAccts := len(res.acctBlob) > 0 && len(rb.coldAccounts) == 0 && len(rb.captured.Accounts) > 0
		compactTxs := len(res.txBlob) > 0 && len(rb.coldTxs) == 0 && len(rb.captured.Txs) > 0
		if !compactAccts && !compactTxs {
			return
		}
		// Never mutate rb.captured in place because live subscriber batches may
		// still hold a pointer to the original *CapturedBank.
		coldCopy := *rb.captured
		var saved, blobBytes uint64
		if compactAccts {
			coldCopy.Accounts = nil
			rb.coldAccounts = res.acctBlob
			saved += res.acctBytes
			blobBytes += uint64(len(res.acctBlob))
		}
		if compactTxs {
			coldCopy.Txs = nil
			rb.coldTxs = res.txBlob
			saved += res.txBytes
			blobBytes += uint64(len(res.txBlob))
		}
		rb.captured = &coldCopy

		oldBytes := rb.approxBytes
		var newBytes uint64
		if oldBytes > saved {
			newBytes = oldBytes - saved + blobBytes
		} else {
			newBytes = blobBytes + 512
		}
		if h.retainedBytes >= oldBytes {
			h.retainedBytes -= oldBytes
		} else {
			h.retainedBytes = 0
		}
		rb.approxBytes = newBytes
		h.retainedBytes += newBytes
		h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
		return
	}
}

func (h *Hub) effectiveColdHotWindow() int {
	for _, entry := range h.subs {
		if entry.opts.Level > bankview.Processed {
			return coldHotWindow
		}
	}
	return coldHotWindowProcessed
}

func (h *Hub) maybeScheduleColdCompact() {
	hotWindow := h.effectiveColdHotWindow()
	if len(h.retained) <= hotWindow {
		return
	}
	// Compacting accounts always pays off on large account streams; gate Tx
	// compaction until retained bytes approach memory pressure so lean/moderate
	// tx-only workloads avoid unnecessary S2 compression CPU while heavy
	// full-stream workloads keep their full RSS savings.
	resumeBytes := uint64(h.cfg.ResumeMB) << 20
	txCompactFloor := resumeBytes / 4
	if txCompactFloor > 128<<20 {
		txCompactFloor = 128 << 20
	}
	effectiveRetained := h.retainedBytes
	if effectiveRetained > h.pendingCompactAcctBytes {
		effectiveRetained -= h.pendingCompactAcctBytes
	} else {
		effectiveRetained = 0
	}
	allowTxCompact := effectiveRetained >= txCompactFloor
	cutoff := len(h.retained) - hotWindow
	for i := 0; i < cutoff; i++ {
		rb := h.retained[i]
		if rb.coldCompacting || rb.coldFailed || rb.dead {
			continue
		}
		needAccts := len(rb.coldAccounts) == 0 && len(rb.captured.Accounts) > 0 && rb.acctApproxBytes >= coldMinAccountBytes
		needTxs := allowTxCompact && !needAccts && len(rb.coldTxs) == 0 && len(rb.captured.Txs) > 0 && rb.txApproxBytes >= coldMinAccountBytes
		if !needAccts && !needTxs {
			continue
		}
		job := coldCompactJob{bank: rb.captured.Bank, epoch: h.compactEpoch}
		if needAccts {
			job.accts = rb.captured.Accounts
			job.acctBytes = rb.acctApproxBytes
		}
		if needTxs {
			job.txs = rb.captured.Txs
			job.txBytes = rb.txApproxBytes
		}
		select {
		case h.coldCompactCh <- job:
			rb.coldCompacting = true
			if needAccts {
				h.pendingCompactAcctBytes += rb.acctApproxBytes
			}
		default:
			return
		}
	}
}

// PublishBank hands a sealed capture from replay to the hub without blocking.
// If the bounded capture channel is full or the capture itself overflowed its
// per-bank byte budget, a non-blocking gap signal is recorded instead.
func (h *Hub) PublishBank(cb *CapturedBank) {
	if h == nil || cb == nil {
		return
	}
	if cb.Incomplete {
		h.recordGap(cb.Bank, cb.IncompleteReason)
		return
	}
	select {
	case h.captureCh <- captureMsg{kind: capBank, bank: cb}:
		h.metrics.CapturesAccepted.Add(1)
	default:
		h.recordGap(cb.Bank, "capture queue full")
	}
}

// PublishStreamOpen registers a streaming bank opening and emits SlotCreated
// to active Processed subscribers without releasing data to Notarized/Finalized.
func (h *Hub) PublishStreamOpen(bank BankID, parent uint64) {
	h.PublishStreamOpenWithUnion(bank, parent, nil)
}

// PublishStreamOpenWithUnion registers a streaming bank opening carrying the
// exact *UnionFilter snapshot captured by replay for that bank.
func (h *Hub) PublishStreamOpenWithUnion(bank BankID, parent uint64, u *UnionFilter) {
	if h == nil {
		return
	}
	select {
	case h.captureCh <- captureMsg{kind: capStreamOpen, bankID: bank, parent: parent, union: u}:
	default:
		h.recordGap(bank, "capture queue full on stream open")
	}
}

// PublishStreamDelta emits an intra-slot group of committed transactions and
// accounts to active Processed subscribers during streaming execution.
func (h *Hub) PublishStreamDelta(delta *CapturedDelta) {
	if h == nil || delta == nil {
		return
	}
	if delta.Incomplete {
		h.recordGap(delta.Bank, delta.IncompleteReason)
		return
	}
	select {
	case h.captureCh <- captureMsg{kind: capStreamDelta, delta: delta}:
	default:
		h.recordGap(delta.Bank, "capture queue full on stream delta")
	}
}

// AbandonBank voids a single bank execution (identified by BankID) and emits
// SlotDead to any subscribers that observed it.
func (h *Hub) AbandonBank(bank BankID, reason string) {
	h.pushControl(controlEvent{kind: ctrlAbandonBank, bank: bank, reason: reason})
}

func (h *Hub) recordGap(bank BankID, reason string) {
	h.metrics.CapturesDropped.Add(1)
	h.gapMu.Lock()
	if len(h.gaps) < maxControlQueueEntries {
		h.gaps = append(h.gaps, gapEvent{bank: bank, reason: reason})
	}
	h.gapMu.Unlock()
	select {
	case h.gapWakeCh <- struct{}{}:
	default:
	}
}

func (h *Hub) pushControl(ev controlEvent) {
	if h == nil {
		return
	}
	h.metrics.ControlEvents.Add(1)
	h.ctrlMu.Lock()
	if len(h.ctrlQueue) >= maxControlQueueEntries {
		h.ctrlOverflow = true
	} else {
		h.ctrlQueue = append(h.ctrlQueue, ev)
	}
	h.ctrlMu.Unlock()
	select {
	case h.ctrlWakeCh <- struct{}{}:
	default:
	}
}

// MarkFirstShred notifies unfiltered slot subscribers that UDP/Turbine
// received the first shred of slot. Never blocks the caller or triggers gap errors.
func (h *Hub) MarkFirstShred(slot uint64) {
	if h == nil || slot == 0 || !h.hasFirstShredSub.Load() {
		return
	}
	select {
	case h.firstShredCh <- slot:
	default:
	}
}

// MarkSlotCompleted notifies unfiltered slot subscribers immediately when
// UDP/Turbine finishes assembling all shreds for slot (before replay executes).
// Never blocks the caller or triggers gap errors.
func (h *Hub) MarkSlotCompleted(slot, parent uint64) {
	if h == nil || slot == 0 || !h.hasFirstShredSub.Load() {
		return
	}
	select {
	case h.slotCompletedCh <- slotCompletedMsg{slot: slot, parent: parent}:
	default:
	}
}

// MarkNotarized notifies the hub that slot with blockID received a verified
// notarization certificate.
func (h *Hub) MarkNotarized(slot uint64, blockID solana.Hash) {
	h.pushControl(controlEvent{kind: ctrlNotarize, slot: slot, blockID: blockID})
}

// MarkConfirmed notifies the hub that the retained bank matching (slot, blockhash)
// and its verified ancestor chain have been optimistically confirmed by the cluster
// (pre-Alpenglow delegated finality path; ignored if Alpenglow notarization is active
// or if no retained bank matches the exact blockhash).
func (h *Hub) MarkConfirmed(slot uint64, blockhash solana.Hash) {
	if h == nil || slot == 0 || blockhash == (solana.Hash{}) {
		return
	}
	h.pushControl(controlEvent{kind: ctrlConfirmThrough, slot: slot, blockID: blockhash})
}

// MarkFinalized notifies the hub that slot (with optional blockID) is finalized.
func (h *Hub) MarkFinalized(slot uint64, blockID solana.Hash) {
	h.pushControl(controlEvent{kind: ctrlFinalize, slot: slot, blockID: blockID})
}

// MarkDurable notifies the hub that slot has been folded to durable storage.
func (h *Hub) MarkDurable(slot uint64) {
	h.pushControl(controlEvent{kind: ctrlDurable, slot: slot})
}

// Abandon notifies the hub that unfinalized banks at or above fromSlot were
// evicted (e.g. fork switch).
func (h *Hub) Abandon(fromSlot uint64, reason string) {
	h.pushControl(controlEvent{kind: ctrlAbandon, slot: fromSlot, reason: reason})
}

// Reset notifies the hub that replay reset its bank views (e.g. run start/restart).
func (h *Hub) Reset() {
	h.pushControl(controlEvent{kind: ctrlReset})
}

// Subscribe registers a new subscription under id (used for resume grace and
// metrics). The subscription ends when ctx is canceled, Close is called, or a
// terminal hub error occurs.
func (h *Hub) Subscribe(ctx context.Context, id string, opts Options, parts map[string]Filter) (*Subscription, error) {
	if h == nil {
		return nil, ErrHubClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateParts(parts, h.cfg); err != nil {
		return nil, err
	}
	var fromCopy *uint64
	if opts.FromSlot != nil {
		v := *opts.FromSlot
		fromCopy = &v
	}
	optsCopy := Options{Level: opts.Level, FromSlot: fromCopy}
	// Compile the subscription off the hub dispatcher goroutine so large
	// (e.g. 100k-key) subscriptions never stall dispatch for other tenants.
	// compileSubscription already deep-clones parts.
	compiled := compileSubscription(parts)
	req := subscribeReq{
		ctx:      ctx,
		id:       id,
		opts:     optsCopy,
		parts:    compiled.parts,
		compiled: compiled,
		reply:    make(chan subscribeResp, 1),
	}
	select {
	case h.subReqCh <- req:
	case <-h.ctx.Done():
		return nil, ErrHubClosed
	case <-h.doneCh:
		return nil, ErrHubClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case resp := <-req.reply:
		if h.ctx.Err() != nil {
			if resp.needHistory {
				h.histWg.Done()
			}
			if resp.sub != nil {
				resp.sub.Close()
			}
			return nil, ErrHubClosed
		}
		if !resp.needHistory {
			return resp.sub, resp.err
		}
		return h.completeHistorySubscribe(ctx, id, optsCopy, req.parts, resp)
	case <-h.doneCh:
		select {
		case resp := <-req.reply:
			if resp.needHistory {
				h.histWg.Done()
			}
			if resp.sub != nil {
				resp.sub.Close()
			}
		default:
		}
		return nil, ErrHubClosed
	}
}

func (h *Hub) completeHistorySubscribe(ctx context.Context, id string, opts Options, parts map[string]Filter, resp subscribeResp) (*Subscription, error) {
	sub := resp.sub
	hp := resp.histProvider
	fromSlot := *opts.FromSlot

	// Link caller ctx to h.ctx so Hub.Close cancels in-flight Range/Slots calls
	// promptly rather than blocking h.histWg.Wait().
	histCtx, cancelHist := context.WithCancel(ctx)
	stopLink := context.AfterFunc(h.ctx, cancelHist)
	defer stopLink()
	defer cancelHist()

	handedOff := false
	defer func() {
		if !handedOff {
			h.histWg.Done()
			sub.Close()
		}
	}()

	firstHist, lastHist, ok, rerr := hp.Range(histCtx)
	if h.ctx.Err() != nil {
		return nil, ErrHubClosed
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	minServable := firstHist
	if !ok && resp.hasLive {
		minServable = resp.liveMinSlot
	}
	failOut := func(first uint64, reason string) (*Subscription, error) {
		h.metrics.OutOfRangeRejects.Add(1)
		return nil, &OutOfRangeError{FirstServableSlot: first, Reason: reason}
	}
	if rerr != nil {
		return failOut(minServable, rerr.Error())
	}
	if !ok {
		return failOut(minServable, "no persisted history available")
	}
	if fromSlot < firstHist {
		return failOut(firstHist, "requested slot is older than retained history")
	}
	if !resp.hasLive && fromSlot > lastHist+1 {
		return failOut(firstHist, "requested slot is ahead of persisted history tip")
	}

	targetEnd := lastHist
	useParentBridge := resp.hasLive && resp.hasLiveBridgeParent && !(resp.liveBridgeParent == 0 && firstHist > 0)
	if resp.hasLive {
		if useParentBridge {
			if resp.liveBridgeParent > lastHist || resp.liveBridgeParent < firstHist {
				return failOut(resp.liveMinSlot, "gap between persisted history and in-memory window")
			}
		} else if resp.liveMinSlot > lastHist+1 {
			return failOut(resp.liveMinSlot, "gap between persisted history and in-memory window")
		}
		if resp.liveMinSlot > 0 && resp.liveMinSlot-1 < targetEnd {
			targetEnd = resp.liveMinSlot - 1
		}
	}

	var slots []uint64
	if fromSlot <= targetEnd {
		var serr error
		slots, serr = hp.Slots(histCtx, fromSlot, targetEnd)
		if h.ctx.Err() != nil {
			return nil, ErrHubClosed
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if serr != nil {
			return failOut(minServable, serr.Error())
		}
		if useParentBridge && fromSlot <= resp.liveBridgeParent && resp.liveBridgeParent <= targetEnd {
			if _, found := slices.BinarySearch(slots, resp.liveBridgeParent); !found {
				return failOut(resp.liveMinSlot, "gap between persisted history and in-memory window")
			}
		}
	}
	if h.ctx.Err() != nil {
		return nil, ErrHubClosed
	}

	handedOff = true
	go h.runHistoryReplay(sub, resp.compiled, hp, slots, targetEnd, resp.entryUnion, opts.Level)
	return sub, nil
}

func (h *Hub) runHistoryReplay(sub *Subscription, compiled *compiledSub, hp HistoryProvider, slots []uint64, targetEnd uint64, filter *UnionFilter, level bankview.Level) {
	defer h.histWg.Done()
	replayCtx, cancelReplay := context.WithCancel(h.ctx)
	doneWatch := make(chan struct{})
	defer func() {
		close(doneWatch)
		cancelReplay()
	}()
	go func() {
		select {
		case <-sub.doneCh:
			cancelReplay()
		case <-doneWatch:
		}
	}()

	status := statusForLevel(level)
	emitSlot := func(slot uint64, cb *CapturedBank, err error) bool {
		if err != nil {
			if h.ctx.Err() != nil {
				return false
			}
			select {
			case <-sub.doneCh:
				if sub.Err() == nil {
					return false
				}
			default:
			}
			h.sendHistFinish(sub, targetEnd, err)
			return false
		}
		if cb != nil && cb.Incomplete {
			reason := cb.IncompleteReason
			if reason == "" {
				reason = "history capture exceeded bank byte budget"
			}
			h.sendHistFinish(sub, targetEnd, fmt.Errorf("history bank %d incomplete: %s", slot, reason))
			return false
		}
		enqueueOrFinish := func(b *Batch) bool {
			if sub.enqueue(b) {
				return true
			}
			if errors.Is(sub.Err(), ErrSlowConsumer) {
				h.sendHistFinish(sub, targetEnd, ErrSlowConsumer)
			}
			return false
		}
		if !enqueueOrFinish(compiled.buildBatch(cb, level, status, "")) {
			return false
		}
		if level < bankview.Finalized {
			finBatch := compiled.buildStatusBatch(cb, bankview.Finalized, SlotFinalized, "")
			if level < bankview.Notarized {
				finBatch.ImpliedConfirmed = true
			}
			if !enqueueOrFinish(finBatch) {
				return false
			}
		}
		if level < bankview.Durable {
			if !enqueueOrFinish(compiled.buildStatusBatch(cb, bankview.Durable, SlotDurable, "")) {
				return false
			}
		}
		return true
	}

	const histPipelineWorkers = 4
	if len(slots) < histPipelineWorkers {
		for _, slot := range slots {
			select {
			case <-h.doneCh:
				return
			case <-sub.doneCh:
				return
			default:
			}
			cb, err := hp.ReplayBank(replayCtx, slot, filter, h.cfg.FullTxMetadata)
			if !emitSlot(slot, cb, err) {
				return
			}
		}
		h.sendHistFinish(sub, targetEnd, nil)
		return
	}

	// Bounded parallel prefetch pipeline with fixed-size ring channels (O(1)
	// memory regardless of backfill length) and strict slot-order emission.
	type histResult struct {
		cb  *CapturedBank
		err error
	}
	const windowSize = histPipelineWorkers * 2
	resChs := make([]chan histResult, windowSize)
	for i := range resChs {
		resChs[i] = make(chan histResult, 1)
	}
	sem := make(chan struct{}, histPipelineWorkers)
	windowSem := make(chan struct{}, windowSize)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var workers sync.WaitGroup
		defer workers.Wait()
		for i, slot := range slots {
			select {
			case windowSem <- struct{}{}:
			case <-replayCtx.Done():
				return
			}
			select {
			case sem <- struct{}{}:
			case <-replayCtx.Done():
				return
			}
			workers.Add(1)
			go func(ch chan histResult, s uint64) {
				defer workers.Done()
				defer func() { <-sem }()
				cb, err := hp.ReplayBank(replayCtx, s, filter, h.cfg.FullTxMetadata)
				ch <- histResult{cb: cb, err: err}
			}(resChs[i%windowSize], slot)
		}
	}()
	defer func() {
		cancelReplay()
		wg.Wait()
	}()

	for i, slot := range slots {
		select {
		case <-h.doneCh:
			return
		case <-sub.doneCh:
			return
		case res := <-resChs[i%windowSize]:
			<-windowSem
			if !emitSlot(slot, res.cb, res.err) {
				return
			}
		}
	}
	h.sendHistFinish(sub, targetEnd, nil)
}

func (h *Hub) sendHistFinish(sub *Subscription, lastEnd uint64, err error) {
	req := histFinishReq{sub: sub, lastEnd: lastEnd, err: err}
	select {
	case h.histFinishReqCh <- req:
	case <-h.ctx.Done():
	case <-h.doneCh:
	}
}

// UpdateFilters atomically replaces an active subscription's filter parts. The
// updated interest takes effect from the next bank opened in replay.
func (h *Hub) UpdateFilters(sub *Subscription, parts map[string]Filter) error {
	if h == nil || sub == nil {
		return ErrHubClosed
	}
	if err := ValidateParts(parts, h.cfg); err != nil {
		return err
	}
	// Compile off-dispatcher so dynamic filter updates never stall live dispatch.
	compiled := compileSubscription(parts)
	req := updateFilterReq{
		sub:      sub,
		parts:    compiled.parts,
		compiled: compiled,
		reply:    make(chan error, 1),
	}
	select {
	case h.updateReqCh <- req:
	case <-h.ctx.Done():
		return ErrHubClosed
	case <-h.doneCh:
		return ErrHubClosed
	case <-sub.doneCh:
		return ErrHubClosed
	}
	select {
	case err := <-req.reply:
		return err
	case <-h.ctx.Done():
		return ErrHubClosed
	case <-h.doneCh:
		return ErrHubClosed
	}
}

func (h *Hub) unsubscribe(sub *Subscription) {
	if h == nil || sub == nil {
		return
	}
	select {
	case h.unsubReqCh <- unsubReq{sub: sub}:
	case <-h.ctx.Done():
	case <-h.doneCh:
	}
}

func (h *Hub) drainSlotPreSignals() {
	for {
		select {
		case slot := <-h.firstShredCh:
			h.handleFirstShred(slot)
		case sc := <-h.slotCompletedCh:
			h.handleSlotCompleted(sc.slot, sc.parent)
		default:
			return
		}
	}
}

func (h *Hub) runDispatcher() {
	defer func() {
		if drainTimeout := time.Duration(h.closeDrainTimeout.Load()); drainTimeout > 0 {
			h.drainSlotPreSignals()
			h.drainCaptures()
			h.drainGaps()
			h.drainControls()
			if len(h.subs) > 0 {
				subs := make([]*Subscription, 0, len(h.subs))
				for sub := range h.subs {
					sub.finishDrain(ErrHubClosed)
					subs = append(subs, sub)
				}
				timer := time.NewTimer(drainTimeout)
				timedOut := false
				for _, sub := range subs {
					select {
					case <-sub.pumpDone:
					case <-timer.C:
						timedOut = true
					}
					if timedOut {
						for _, rem := range subs {
							rem.finish(ErrHubClosed)
						}
						break
					}
				}
				timer.Stop()
			}
		} else {
			for sub := range h.subs {
				sub.finish(ErrHubClosed)
			}
		}
		h.subs = nil
		h.union.Store(nil)
		close(h.doneCh)
	}()

	graceTicker := time.NewTicker(10 * time.Second)
	defer graceTicker.Stop()

	for {
		// Always drain unsubscribes before captures/subscribes so closed
		// subscribers never race with immediate reconnects or inflate SlowDisconnects.
		h.drainUnsubscribes()
		// Always drain captures before control events so a bank submitted just
		// before MarkFinalized/Abandon is in retained before the control fires.
		h.drainColdResults()
		h.drainCaptures()
		h.drainGaps()
		h.drainControls()

		select {
		case <-h.ctx.Done():
			return
		case res := <-h.coldDoneCh:
			h.handleColdCompactResult(res)
		case slot := <-h.firstShredCh:
			h.handleFirstShred(slot)
		case sc := <-h.slotCompletedCh:
			h.handleSlotCompleted(sc.slot, sc.parent)
		case msg := <-h.captureCh:
			h.drainUnsubscribes()
			h.handleCaptureMsg(msg)
		case <-h.gapWakeCh:
			h.drainUnsubscribes()
			h.drainCaptures()
			h.drainGaps()
		case <-h.ctrlWakeCh:
			h.drainUnsubscribes()
			h.drainCaptures()
			h.drainGaps()
			h.drainControls()
		case req := <-h.subReqCh:
			h.drainUnsubscribes()
			h.drainCaptures()
			h.drainGaps()
			h.drainControls()
			var batch [64]subscribeReq
			n := drainChanBatch(h.subReqCh, req, batch[:])
			if n == 1 {
				h.handleSubscribe(batch[0])
			} else {
				h.handleSubscribeBatch(batch[:n])
			}
		case req := <-h.updateReqCh:
			h.drainUnsubscribes()
			var batch [64]updateFilterReq
			n := drainChanBatch(h.updateReqCh, req, batch[:])
			if n == 1 {
				h.handleUpdateFilters(batch[0])
			} else {
				h.handleUpdateFiltersBatch(batch[:n])
			}
		case req := <-h.unsubReqCh:
			var batch [64]unsubReq
			n := drainChanBatch(h.unsubReqCh, req, batch[:])
			h.handleUnsubscribeBatch(batch[:n])
		case req := <-h.histFinishReqCh:
			h.drainUnsubscribes()
			h.handleHistFinish(req)
		case req := <-h.firstAvailReqCh:
			h.drainCaptures()
			h.drainGaps()
			h.drainControls()
			req.reply <- h.currentFirstAvailInfo()
		case <-graceTicker.C:
			h.expireGrace(time.Now())
		}
	}
}

func drainChanBatch[T any](ch <-chan T, first T, dst []T) int {
	dst[0] = first
	n := 1
	for n < len(dst) {
		select {
		case next := <-ch:
			dst[n] = next
			n++
		default:
			return n
		}
	}
	return n
}

func (h *Hub) drainUnsubscribes() {
	var batch [64]unsubReq
	for {
		select {
		case first := <-h.unsubReqCh:
			n := drainChanBatch(h.unsubReqCh, first, batch[:])
			h.handleUnsubscribeBatch(batch[:n])
		default:
			return
		}
	}
}

func (h *Hub) drainCaptures() {
	for {
		select {
		case msg := <-h.captureCh:
			h.handleCaptureMsg(msg)
		default:
			return
		}
	}
}

func (h *Hub) handleCaptureMsg(msg captureMsg) {
	switch msg.kind {
	case capBank:
		h.handleCapturedBank(msg.bank)
	case capStreamOpen:
		h.handleStreamOpen(msg.bankID, msg.parent, msg.union)
	case capStreamDelta:
		h.handleStreamDelta(msg.delta)
	}
}

func (h *Hub) drainGaps() {
	h.gapMu.Lock()
	gaps := h.gaps
	h.gaps = nil
	h.gapMu.Unlock()
	if len(gaps) == 0 {
		return
	}
	h.drainCaptures()
	for _, g := range gaps {
		h.handleGap(g)
	}
}

func (h *Hub) drainControls() {
	h.ctrlMu.Lock()
	overflow := h.ctrlOverflow
	h.ctrlOverflow = false
	events := h.ctrlQueue
	h.ctrlQueue = nil
	h.ctrlMu.Unlock()
	if !overflow && len(events) == 0 {
		return
	}
	h.drainCaptures()
	h.drainGaps()

	if overflow {
		h.closeAllWithGap(BankID{}, "control queue overflow")
		h.clearRetained()
		return
	}
	for _, ev := range events {
		switch ev.kind {
		case ctrlNotarize:
			h.handleNotarized(ev.slot, ev.blockID)
		case ctrlConfirmThrough:
			h.handleConfirmed(ev.slot, ev.blockID)
		case ctrlFinalize:
			h.handleFinalized(ev.slot, ev.blockID)
		case ctrlDurable:
			h.handleDurable(ev.slot)
		case ctrlAbandon:
			h.handleAbandon(ev.slot, ev.reason)
		case ctrlAbandonBank:
			h.handleAbandonBank(ev.bank, ev.reason)
		case ctrlReset:
			h.handleReset()
		}
	}
}

func (h *Hub) handleGap(g gapEvent) {
	if !h.hasGapBefore || g.bank.Slot >= h.lastGapBank.Slot {
		h.hasGapBefore = true
		h.lastGapBank = g.bank
	}
	if g.bank.Slot+1 > h.firstServableSlot {
		h.firstServableSlot = g.bank.Slot + 1
	}
	if ss, ok := h.streaming[g.bank]; ok {
		delete(h.streaming, g.bank)
		if h.streamingBytes >= ss.bytes {
			h.streamingBytes -= ss.bytes
		} else {
			h.streamingBytes = 0
		}
		ss.dead = true
		h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
	}
	removedAny := false
	for sub := range h.subs {
		// Every subscriber whose commitment level could include this bank gets ErrGap.
		last := sub.lastDeliveredBank()
		if h.removeSubscriberNoRebuild(sub, false) {
			removedAny = true
		}
		sub.finish(&GapError{LastBank: last, Reason: g.reason})
		h.metrics.GapDisconnects.Add(1)
	}
	if removedAny {
		_ = h.rebuildUnion()
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
	}
}

func (h *Hub) closeAllWithGap(last BankID, reason string) {
	removedAny := false
	for sub := range h.subs {
		delivered := sub.lastDeliveredBank()
		if delivered == (BankID{}) {
			delivered = last
		}
		if h.removeSubscriberNoRebuild(sub, false) {
			removedAny = true
		}
		sub.finish(&GapError{LastBank: delivered, Reason: reason})
		h.metrics.GapDisconnects.Add(1)
	}
	if removedAny {
		_ = h.rebuildUnion()
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
	}
}

func (h *Hub) clearRetained() {
	h.retained = nil
	h.retainedBytes = 0
	h.pendingCompactAcctBytes = 0
	h.compactEpoch++
	h.streaming = make(map[BankID]*streamingState)
	h.streamingBytes = 0
	h.hasServableRange = false
	h.lastFinalizedSlot = 0
	h.firstShredSeen = make(map[uint64]struct{})
	h.firstShredOrder.Clear()
	h.slotCompletedSeen = make(map[uint64]struct{})
	h.slotCompletedOrder.Clear()
	h.metrics.RetainedBanks.Store(0)
	h.metrics.RetainedBytes.Store(0)
}

func (h *Hub) handleStreamOpen(bank BankID, parent uint64, u *UnionFilter) {
	if u == nil {
		u = h.union.Load()
	}
	cb := &CapturedBank{
		Bank:   bank,
		Parent: parent,
		Union:  u,
	}
	ss := &streamingState{
		captured:   cb,
		unions:     []*UnionFilter{u},
		streamedTo: make(map[*Subscription]struct{}),
		skipStream: make(map[*Subscription]struct{}),
		skipBank:   make(map[*Subscription]struct{}),
	}
	if old, exists := h.streaming[bank]; exists && old != nil {
		if h.streamingBytes >= old.bytes {
			h.streamingBytes -= old.bytes
		} else {
			h.streamingBytes = 0
		}
		h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
	}
	h.streaming[bank] = ss
	for _, entry := range h.subs {
		if entry.opts.Level != bankview.Processed {
			continue
		}
		cs := entry.selectCompiled(ss.covers)
		if cs == nil {
			ss.skipStream[entry.sub] = struct{}{}
			ss.skipBank[entry.sub] = struct{}{}
			continue
		}
		batch := cs.buildStatusBatch(cb, bankview.Processed, SlotCreated, "")
		if h.deliver(entry, batch, true) {
			ss.streamedTo[entry.sub] = struct{}{}
		}
	}
}

func (h *Hub) handleStreamDelta(delta *CapturedDelta) {
	if delta == nil {
		return
	}
	ss, ok := h.streaming[delta.Bank]
	if !ok {
		u := delta.Union
		if u == nil {
			u = h.union.Load()
		}
		ss = &streamingState{
			captured: &CapturedBank{
				Bank:   delta.Bank,
				Parent: delta.Parent,
				Union:  u,
			},
			unions:     []*UnionFilter{u},
			streamedTo: make(map[*Subscription]struct{}),
			skipStream: make(map[*Subscription]struct{}),
			skipBank:   make(map[*Subscription]struct{}),
		}
		h.streaming[delta.Bank] = ss
	}
	if ss.dead {
		return
	}
	deltaBytes := estimateCapturedDeltaBytes(delta)
	maxBankBytes := uint64(h.cfg.MaxBankCaptureMB) << 20
	if maxBankBytes > 0 && ss.bytes+deltaBytes > maxBankBytes {
		h.handleGap(gapEvent{bank: delta.Bank, reason: "streaming bank byte budget exceeded"})
		return
	}
	ss.bytes += deltaBytes
	h.streamingBytes += deltaBytes
	h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
	if delta.Union != nil && !slices.Contains(ss.unions, delta.Union) {
		ss.unions = append(ss.unions, delta.Union)
	}
	if len(delta.Txs) > 0 {
		ss.captured.Txs = append(ss.captured.Txs, delta.Txs...)
	}
	if len(delta.Accounts) > 0 {
		ss.captured.Accounts = append(ss.captured.Accounts, delta.Accounts...)
	}
	ss.captured.ApproxBytes += deltaBytes

	deltaCovers := func(parts map[string]Filter) bool {
		if delta.Union != nil {
			return delta.Union.Covers(parts)
		}
		return ss.covers(parts)
	}
	if r := h.router; r != nil {
		deltaCB := CapturedBank{
			Bank:     delta.Bank,
			Parent:   delta.Parent,
			Txs:      delta.Txs,
			Accounts: delta.Accounts,
		}
		var activeAcctMask, activeTxMask subMask
		h.routerScratch.prepare(len(r.subs))
		compiledForIdx := h.routerScratch.compiled
		for idx, entry := range r.subs {
			if _, ok := h.subs[entry.sub]; !ok {
				continue
			}
			if entry.opts.Level != bankview.Processed {
				continue
			}
			if _, skip := ss.skipStream[entry.sub]; skip {
				continue
			}
			if _, skip := ss.skipBank[entry.sub]; skip {
				continue
			}
			cs := entry.selectCompiled(deltaCovers)
			if cs == nil {
				ss.skipStream[entry.sub] = struct{}{}
				ss.skipBank[entry.sub] = struct{}{}
				continue
			}
			compiledForIdx[idx] = cs
			if cs == entry.compiled {
				activeAcctMask.set(idx)
				activeTxMask.set(idx)
			}
		}
		hasAccts, hasTxs := r.routeBank(&deltaCB, activeAcctMask, activeTxMask, &h.routerScratch)
		plans := r.buildRoutedBatches(&deltaCB, bankview.Processed, SlotCreated, "", true, hasAccts, hasTxs, compiledForIdx, h.routerScratch.acctIndices, h.routerScratch.txIndices, false)
		clear(compiledForIdx)
		for i := range plans {
			p := plans[i]
			if h.deliver(p.entry, p.batch, true) {
				ss.streamedTo[p.entry.sub] = struct{}{}
			}
		}
		return
	}
	for _, entry := range h.subs {
		if entry.opts.Level != bankview.Processed {
			continue
		}
		if _, skip := ss.skipStream[entry.sub]; skip {
			continue
		}
		if _, skip := ss.skipBank[entry.sub]; skip {
			continue
		}
		cs := entry.selectCompiled(deltaCovers)
		if cs == nil {
			ss.skipStream[entry.sub] = struct{}{}
			ss.skipBank[entry.sub] = struct{}{}
			continue
		}
		batch := cs.buildStreamingBatch(delta)
		if h.deliver(entry, batch, true) {
			ss.streamedTo[entry.sub] = struct{}{}
		}
	}
}

func (h *Hub) handleCapturedBank(cb *CapturedBank) {
	started := time.Now()
	tailCB := cb
	var ss *streamingState
	var wasStreaming bool
	if ss, wasStreaming = h.streaming[cb.Bank]; wasStreaming {
		delete(h.streaming, cb.Bank)
		if h.streamingBytes >= ss.bytes {
			h.streamingBytes -= ss.bytes
		} else {
			h.streamingBytes = 0
		}
		if !ss.dead {
			merged := *cb
			if len(ss.captured.Txs) > 0 {
				txs := make([]TxEvent, 0, len(ss.captured.Txs)+len(cb.Txs))
				txs = append(txs, ss.captured.Txs...)
				txs = append(txs, cb.Txs...)
				merged.Txs = txs
			}
			if len(ss.captured.Accounts) > 0 {
				accts := make([]AccountEvent, 0, len(ss.captured.Accounts)+len(cb.Accounts))
				accts = append(accts, ss.captured.Accounts...)
				accts = append(accts, cb.Accounts...)
				if len(accts) > 1 {
					sort.Slice(accts, func(i, j int) bool {
						return accts[i].WriteVersion < accts[j].WriteVersion
					})
				}
				merged.Accounts = accts
				merged.AccountApproxBytes = 0
			}
			if tailCB.ApproxBytes > 0 {
				merged.ApproxBytes = tailCB.ApproxBytes + ss.captured.ApproxBytes
			} else {
				// Recompute over the merged prefix+tail so tail size is never dropped.
				merged.ApproxBytes = 0
			}
			cb = &merged
		}
	}

	acctBytes := cb.AccountApproxBytes
	if acctBytes == 0 && len(cb.Accounts) > 0 {
		acctBytes = accountSliceApproxBytes(cb.Accounts)
	}
	approxBytes := estimateCapturedBytes(cb)
	var txBytes uint64
	if len(cb.Txs) > 0 {
		if approxBytes > acctBytes {
			txBytes = approxBytes - acctBytes
		}
	}
	rb := &retainedBank{
		captured:        cb,
		acctApproxBytes: acctBytes,
		txApproxBytes:   txBytes,
		highestLevel:    bankview.Processed,
		approxBytes:     approxBytes,
	}
	if cb.ApproxBytes == 0 {
		cb.ApproxBytes = rb.approxBytes
	}
	if ss != nil {
		if len(ss.unions) > 0 {
			rb.extraUnions = slices.Clone(ss.unions)
		}
		if len(ss.skipBank) > 0 {
			rb.skipSubs = ss.skipBank
		}
	}
	rb.minUnionGen, rb.maxUnionGen = computeUnionGenRange(cb.Union, rb.extraUnions)
	h.retained = append(h.retained, rb)
	h.retainedBytes += rb.approxBytes
	h.maybeScheduleColdCompact()
	if !h.hasServableRange {
		h.hasServableRange = true
		if !h.hasGapBefore || cb.Bank.Slot > h.firstServableSlot {
			h.firstServableSlot = cb.Bank.Slot
		}
	}
	h.metrics.LastProcessedSlot.Store(cb.Bank.Slot)

	if h.router != nil && ss == nil {
		r := h.router
		var activeAcctMask, activeTxMask subMask
		h.routerScratch.prepare(len(r.subs))
		compiledForIdx := h.routerScratch.compiled
		for idx, entry := range r.subs {
			if _, ok := h.subs[entry.sub]; !ok {
				continue
			}
			cs := entry.selectCompiledForBank(rb)
			if cs == nil {
				if rb.skipSubs == nil {
					rb.skipSubs = make(map[*Subscription]struct{})
				}
				rb.skipSubs[entry.sub] = struct{}{}
				if entry.bufferingHistory && (entry.histGapMinSlot == 0 || cb.Bank.Slot < entry.histGapMinSlot) {
					entry.histGapMinSlot = cb.Bank.Slot
				}
				continue
			}
			if entry.opts.Level != bankview.Processed {
				continue
			}
			compiledForIdx[idx] = cs
			if cs == entry.compiled {
				activeAcctMask.set(idx)
				activeTxMask.set(idx)
			}
		}
		hasAccts, hasTxs := r.routeBank(cb, activeAcctMask, activeTxMask, &h.routerScratch)
		plans := r.buildRoutedBatches(cb, bankview.Processed, SlotProcessed, "", false, hasAccts, hasTxs, compiledForIdx, h.routerScratch.acctIndices, h.routerScratch.txIndices, true)
		clear(compiledForIdx)
		for i := range plans {
			h.deliver(plans[i].entry, plans[i].batch, true)
		}
	} else {
		for _, entry := range h.subs {
			cs := entry.selectCompiledForBank(rb)
			if cs == nil {
				if rb.skipSubs == nil {
					rb.skipSubs = make(map[*Subscription]struct{})
				}
				rb.skipSubs[entry.sub] = struct{}{}
				if entry.bufferingHistory && (entry.histGapMinSlot == 0 || cb.Bank.Slot < entry.histGapMinSlot) {
					entry.histGapMinSlot = cb.Bank.Slot
				}
				continue
			}
			if entry.opts.Level != bankview.Processed {
				continue
			}
			if ss != nil {
				if _, skip := ss.skipBank[entry.sub]; skip {
					continue
				}
				if _, streamed := ss.streamedTo[entry.sub]; streamed {
					batch := cs.buildBatchWithBlockSource(tailCB, cb, bankview.Processed, SlotProcessed, "")
					batch.CompletedAlreadySent = entry.hasCompletedSlot(cb.Bank.Slot)
					h.deliver(entry, batch, true)
					continue
				}
			}
			batch := cs.buildBatch(cb, bankview.Processed, SlotProcessed, "")
			batch.CompletedAlreadySent = entry.hasCompletedSlot(cb.Bank.Slot)
			h.deliver(entry, batch, true)
		}
	}

	h.pruneRetained()
	h.metrics.RetainedBanks.Store(int64(len(h.retained)))
	h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
	h.metrics.LastDispatchLagNanos.Store(time.Since(started).Nanoseconds())
}

func estimateCapturedDeltaBytes(d *CapturedDelta) uint64 {
	total := d.ApproxBytes
	if total == 0 {
		for i := range d.Accounts {
			total += 160 + uint64(len(d.Accounts[i].Data))
		}
		for i := range d.Txs {
			total += estimateTxEventBytes(&d.Txs[i])
		}
	}
	return total
}

func estimateCapturedBytes(cb *CapturedBank) uint64 {
	total := cb.ApproxBytes + 512
	if total == 512 {
		for i := range cb.Accounts {
			total += 208 + uint64(len(cb.Accounts[i].Data))
		}
		for i := range cb.Txs {
			total += estimateTxEventBytes(&cb.Txs[i])
		}
		total += uint64(len(cb.Entries)) * 80
	}
	return total
}

func (h *Hub) currentFirstAvailInfo() firstAvailInfo {
	info := firstAvailInfo{hasGapBefore: h.hasGapBefore}
	var minSlot uint64
	found := false
	for _, rb := range h.retained {
		s := rb.captured.Bank.Slot
		if !found || s < minSlot {
			minSlot = s
			found = true
		}
	}
	if !found {
		for _, ss := range h.streaming {
			if ss == nil || ss.dead {
				continue
			}
			s := ss.captured.Bank.Slot
			if !found || s < minSlot {
				minSlot = s
				found = true
			}
		}
	}
	if found {
		info.hasLive = true
		info.firstLive = max(minSlot, h.firstServableSlot)
	}
	return info
}

func (h *Hub) handleNotarized(slot uint64, blockID solana.Hash) {
	if blockID == (solana.Hash{}) {
		return
	}
	h.notarizationSeen = true
	var target *retainedBank
	for i := len(h.retained) - 1; i >= 0; i-- {
		rb := h.retained[i]
		if !rb.dead && rb.captured.Bank.Slot == slot && rb.captured.HasBlockID && rb.captured.BlockID == blockID {
			target = rb
			break
		}
	}
	if target == nil || target.reachedNotarized {
		return
	}
	target.reachedNotarized = true
	if target.highestLevel < bankview.Notarized {
		target.highestLevel = bankview.Notarized
	}
	h.dispatchLevelAdvance(target, bankview.Notarized, SlotNotarized, false, false)
}

func (h *Hub) handleConfirmed(slot uint64, blockhash solana.Hash) {
	if h.notarizationSeen || blockhash == (solana.Hash{}) {
		return
	}
	var target *retainedBank
	for i := len(h.retained) - 1; i >= 0; i-- {
		rb := h.retained[i]
		if !rb.dead && rb.captured.Bank.Slot == slot && rb.captured.blockhash() == blockhash {
			target = rb
			break
		}
	}
	if target == nil || target.reachedNotarized {
		return
	}
	// Walk only the verified ancestor chain back to the already-confirmed/finalized
	// frontier so a rival fork sharing a slot number is never promoted.
	seen := make(map[*retainedBank]struct{})
	var chain []*retainedBank
	cur := target
	for cur != nil && !cur.reachedNotarized && !cur.reachedFinalized {
		if _, dup := seen[cur]; dup {
			break
		}
		seen[cur] = struct{}{}
		chain = append(chain, cur)
		cur = h.findParentBank(cur)
	}
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	for _, rb := range chain {
		rb.reachedNotarized = true
		if rb.highestLevel < bankview.Notarized {
			rb.highestLevel = bankview.Notarized
		}
		h.dispatchLevelAdvance(rb, bankview.Notarized, SlotNotarized, false, false)
	}
}

func (h *Hub) hasRetainedSlot(slot uint64) bool {
	for i := len(h.retained) - 1; i >= 0; i-- {
		if h.retained[i].captured.Bank.Slot == slot {
			return true
		}
	}
	return false
}

func (h *Hub) emitPreSlotSignal(slot, parent uint64, status SlotStatus, trackSent bool) {
	for _, entry := range h.subs {
		if entry.opts.Level != bankview.Processed || entry.bufferingHistory || !entry.compiled.wantPreSlotSignals {
			continue
		}
		batch := &Batch{
			Bank:       BankID{Slot: slot},
			Level:      bankview.Processed,
			Slot:       SlotEvent{Bank: BankID{Slot: slot}, Parent: parent, Status: status},
			PartNames:  entry.compiled.partNames,
			SlotParts:  entry.compiled.slotParts,
			StatusOnly: true,
		}
		if h.deliver(entry, batch, false) && trackSent {
			entry.markSlotCompleted(slot)
		}
	}
}

func (h *Hub) handleFirstShred(slot uint64) {
	if slot == 0 {
		return
	}
	if _, seen := h.firstShredSeen[slot]; seen {
		return
	}
	if _, completed := h.slotCompletedSeen[slot]; completed || h.hasRetainedSlot(slot) {
		return
	}
	h.firstShredSeen[slot] = struct{}{}
	h.firstShredOrder.PushBack(slot)
	if h.firstShredOrder.Len() > maxFirstShredSeen {
		delete(h.firstShredSeen, h.firstShredOrder.PopFront())
	}
	h.emitPreSlotSignal(slot, 0, SlotFirstShredReceived, false)
}

func (h *Hub) handleSlotCompleted(slot, parent uint64) {
	if slot == 0 {
		return
	}
	if _, seen := h.slotCompletedSeen[slot]; seen || h.hasRetainedSlot(slot) {
		return
	}
	h.slotCompletedSeen[slot] = struct{}{}
	h.emitPreSlotSignal(slot, parent, SlotCompleted, true)
	h.slotCompletedOrder.PushBack(slot)
	if h.slotCompletedOrder.Len() > maxFirstShredSeen {
		delete(h.slotCompletedSeen, h.slotCompletedOrder.PopFront())
	}
}

func (h *Hub) handleFinalized(slot uint64, blockID solana.Hash) {
	var target *retainedBank
	if blockID != (solana.Hash{}) {
		for i := len(h.retained) - 1; i >= 0; i-- {
			rb := h.retained[i]
			if rb.dead {
				continue
			}
			if rb.captured.Bank.Slot == slot && rb.captured.HasBlockID && rb.captured.BlockID == blockID {
				target = rb
				break
			}
		}
	} else {
		for _, rb := range h.retained {
			if rb.dead || rb.captured.Bank.Slot > slot {
				continue
			}
			if target == nil || rb.captured.Bank.Slot >= target.captured.Bank.Slot {
				target = rb
			}
		}
	}
	if target == nil || target.reachedFinalized {
		return
	}

	// Build ancestor chain from target back to the last finalized bank.
	chainMap := make(map[*retainedBank]struct{})
	var chain []*retainedBank
	cur := target
	for cur != nil && !cur.reachedFinalized {
		if _, seen := chainMap[cur]; seen {
			break
		}
		chain = append(chain, cur)
		chainMap[cur] = struct{}{}
		cur = h.findParentBank(cur)
	}
	// Reverse chain to ascending slot order.
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}

	// Fail closed if any already-finalized retained bank is contradicted
	// (either higher slot than target, or not an ancestor of target).
	var latestFin *retainedBank
	for _, rb := range h.retained {
		if !rb.reachedFinalized {
			continue
		}
		if latestFin == nil || rb.captured.Bank.Slot >= latestFin.captured.Bank.Slot {
			latestFin = rb
		}
	}
	if latestFin != nil {
		if latestFin.captured.Bank.Slot > target.captured.Bank.Slot {
			return
		}
		if target != latestFin && cur != latestFin {
			return
		}
	}

	// Mark any unfinalized alive banks <= target.Slot NOT on the finalized chain
	// as dead before releasing finalized banks.
	for _, rb := range h.retained {
		if rb.dead || rb.reachedFinalized || rb.captured.Bank.Slot > target.captured.Bank.Slot {
			continue
		}
		if _, onChain := chainMap[rb]; onChain {
			continue
		}
		h.markDead(rb, "not on the finalized chain")
	}

	// Finalize ancestors in ascending slot order.
	for _, rb := range chain {
		rb.reachedFinalized = true
		wasNotarized := rb.reachedNotarized
		if !wasNotarized {
			rb.reachedNotarized = true
			if rb.highestLevel < bankview.Notarized {
				rb.highestLevel = bankview.Notarized
			}
			// If no notarization source released Notarized earlier, release it now.
			h.dispatchLevelAdvance(rb, bankview.Notarized, SlotNotarized, true, false)
		}
		if rb.highestLevel < bankview.Finalized {
			rb.highestLevel = bankview.Finalized
		}
		if rb.captured.Bank.Slot > h.lastFinalizedSlot {
			h.lastFinalizedSlot = rb.captured.Bank.Slot
			h.metrics.LastFinalizedSlot.Store(h.lastFinalizedSlot)
		}
		h.dispatchLevelAdvance(rb, bankview.Finalized, SlotFinalized, false, !wasNotarized)
	}
}

func (h *Hub) findParentBank(child *retainedBank) *retainedBank {
	parentSlot := child.captured.Parent
	for i := len(h.retained) - 1; i >= 0; i-- {
		cand := h.retained[i]
		if cand == child || cand.dead {
			continue
		}
		if cand.captured.Bank.Slot != parentSlot || cand.captured.Bank.Slot >= child.captured.Bank.Slot {
			continue
		}
		if child.captured.HasParentBlockID && cand.captured.HasBlockID && child.captured.ParentBlockID != cand.captured.BlockID {
			continue
		}
		if child.captured.ParentBlockhash != (solana.Hash{}) {
			if candBH := cand.captured.blockhash(); candBH != (solana.Hash{}) && child.captured.ParentBlockhash != candBH {
				continue
			}
		}
		return cand
	}
	return nil
}

func (h *Hub) handleDurable(slot uint64) {
	// Defense-in-depth: if a caller jumps directly to MarkDurable without a
	// prior MarkFinalized, finalize the chain through slot first so retained
	// banks are never stranded unfinalized.
	h.handleFinalized(slot, solana.Hash{})
	for _, rb := range h.retained {
		if rb.dead || !rb.reachedFinalized || rb.reachedDurable || rb.captured.Bank.Slot > slot {
			continue
		}
		rb.reachedDurable = true
		if rb.highestLevel < bankview.Durable {
			rb.highestLevel = bankview.Durable
		}
		h.metrics.LastDurableSlot.Store(rb.captured.Bank.Slot)
		h.dispatchLevelAdvance(rb, bankview.Durable, SlotDurable, false, false)
	}
	h.pruneRetained()
	h.metrics.RetainedBanks.Store(int64(len(h.retained)))
	h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
}

func (h *Hub) handleAbandonBank(bank BankID, reason string) {
	if reason == "" {
		reason = "streaming discard"
	}
	if ss, ok := h.streaming[bank]; ok {
		delete(h.streaming, bank)
		h.streamingBytes = subSat(h.streamingBytes, ss.bytes)
		ss.dead = true
		for sub := range ss.streamedTo {
			if entry, alive := h.subs[sub]; alive {
				batch := entry.compiled.buildStatusBatch(ss.captured, bankview.Processed, SlotDead, reason)
				h.deliver(entry, batch, false)
				delete(entry.seen, bank)
			}
		}
		h.metrics.RetainedBytes.Store(h.retainedBytes + h.streamingBytes)
		return
	}
	for i := len(h.retained) - 1; i >= 0; i-- {
		rb := h.retained[i]
		if rb.captured.Bank == bank {
			h.markDead(rb, reason)
			return
		}
	}
}

func (h *Hub) handleAbandon(fromSlot uint64, reason string) {
	if reason == "" {
		reason = "fork switch"
	}
	for bank, ss := range h.streaming {
		if bank.Slot >= fromSlot {
			h.handleAbandonBank(bank, reason)
			_ = ss
		}
	}
	for _, rb := range h.retained {
		if rb.dead || rb.reachedFinalized || rb.captured.Bank.Slot < fromSlot {
			continue
		}
		h.markDead(rb, reason)
	}
}

func (h *Hub) markDead(rb *retainedBank, reason string) {
	if rb.dead || rb.reachedFinalized {
		return
	}
	rb.dead = true
	rb.deadReason = reason
	for _, entry := range h.subs {
		if _, saw := entry.seen[rb.captured.Bank]; saw {
			batch := entry.compiled.buildStatusBatch(rb.captured, entry.opts.Level, SlotDead, reason)
			h.deliver(entry, batch, false)
		}
	}
}

// dispatchLevelAdvance fans out a commitment transition across all subscribers,
// inflating any cold-compacted bank AT MOST ONCE and using hubRouter when active.
func (h *Hub) dispatchLevelAdvance(rb *retainedBank, reached bankview.Level, status SlotStatus, onlyExactLevel bool, impliedConfirmedForLower bool) {
	if len(h.subs) == 0 {
		return
	}
	var builtCB *CapturedBank
	inflateOnce := func() (*CapturedBank, bool) {
		if builtCB != nil {
			return builtCB, true
		}
		cb, err := rb.bankForBuild()
		if err != nil {
			// Fail closed on corrupted cold blob rather than silently delivering empty accounts.
			h.closeAllWithGap(rb.captured.Bank, fmt.Sprintf("cold bank %d decode failed: %v", rb.captured.Bank.Slot, err))
			return nil, false
		}
		builtCB = cb
		return cb, true
	}

	if h.router != nil {
		r := h.router
		var activeAcctMask, activeTxMask subMask
		h.routerScratch.prepare(len(r.subs))
		compiledForIdx := h.routerScratch.compiled
		var statusPlans []routedBatchPlan
		needInitial := false
		for idx, entry := range r.subs {
			if _, ok := h.subs[entry.sub]; !ok {
				continue
			}
			if onlyExactLevel && entry.opts.Level != reached {
				continue
			}
			if entry.opts.Level > reached {
				continue
			}
			if _, skip := rb.skipSubs[entry.sub]; skip {
				continue
			}
			cs := entry.selectCompiledForBank(rb)
			if cs == nil {
				continue
			}
			_, saw := entry.seen[rb.captured.Bank]
			if !saw && entry.opts.Level == reached {
				compiledForIdx[idx] = cs
				needInitial = true
				if cs == entry.compiled {
					activeAcctMask.set(idx)
					activeTxMask.set(idx)
				}
			} else if saw {
				batch := cs.buildStatusBatch(rb.captured, reached, status, "")
				batch.ImpliedConfirmed = impliedConfirmedForLower && entry.opts.Level < bankview.Notarized
				statusPlans = append(statusPlans, routedBatchPlan{entry: entry, batch: batch})
			}
		}
		var initPlans []routedBatchPlan
		if needInitial {
			cb, ok := inflateOnce()
			if !ok {
				clear(compiledForIdx)
				return
			}
			hasAccts, hasTxs := r.routeBank(cb, activeAcctMask, activeTxMask, &h.routerScratch)
			initPlans = r.buildRoutedBatches(cb, reached, status, "", false, hasAccts, hasTxs, compiledForIdx, h.routerScratch.acctIndices, h.routerScratch.txIndices, false)
		}
		clear(compiledForIdx)
		for i := range initPlans {
			p := initPlans[i]
			p.batch.ImpliedConfirmed = impliedConfirmedForLower && p.entry.opts.Level < bankview.Notarized
			h.deliver(p.entry, p.batch, true)
		}
		for i := range statusPlans {
			p := statusPlans[i]
			h.deliver(p.entry, p.batch, false)
		}
		return
	}

	for _, entry := range h.subs {
		if onlyExactLevel && entry.opts.Level != reached {
			continue
		}
		if entry.opts.Level > reached {
			continue
		}
		if _, skip := rb.skipSubs[entry.sub]; skip {
			continue
		}
		cs := entry.selectCompiledForBank(rb)
		if cs == nil {
			continue
		}
		implied := impliedConfirmedForLower && entry.opts.Level < bankview.Notarized
		_, saw := entry.seen[rb.captured.Bank]
		if !saw && entry.opts.Level == reached {
			cb, ok := inflateOnce()
			if !ok {
				return
			}
			batch := cs.buildBatch(cb, reached, status, "")
			batch.ImpliedConfirmed = implied
			h.deliver(entry, batch, true)
			continue
		}
		if saw {
			batch := cs.buildStatusBatch(rb.captured, reached, status, "")
			batch.ImpliedConfirmed = implied
			h.deliver(entry, batch, false)
		}
	}
}

func (h *Hub) deliver(entry *subscriberEntry, batch *Batch, markSeen bool) bool {
	if entry.bufferingHistory {
		bBytes := estimateBatchBytes(batch)
		if entry.histQueueBytes+bBytes > entry.sub.maxBytes && len(entry.histQueue) > 0 {
			last := entry.sub.lastDeliveredBank()
			h.removeSubscriberLocked(entry.sub, true)
			entry.sub.finish(&SlowConsumerError{LastBank: last})
			h.metrics.SlowDisconnects.Add(1)
			return false
		}
		entry.histQueue = append(entry.histQueue, batch)
		entry.histQueueBytes += bBytes
		if markSeen {
			entry.seen[batch.Bank] = struct{}{}
		}
		return true
	}
	if !entry.sub.enqueue(batch) {
		h.removeSubscriberLocked(entry.sub, true)
		if errors.Is(entry.sub.Err(), ErrSlowConsumer) {
			h.metrics.SlowDisconnects.Add(1)
		}
		return false
	}
	if markSeen {
		entry.seen[batch.Bank] = struct{}{}
	}
	return true
}

func (h *Hub) handleReset() {
	h.metrics.Resets.Add(1)
	if !h.hasServableRange && len(h.retained) == 0 && len(h.streaming) == 0 && !h.hasGapBefore {
		hasSubscriberState := false
		for _, entry := range h.subs {
			if len(entry.seen) > 0 {
				hasSubscriberState = true
				break
			}
		}
		if !hasSubscriberState {
			return
		}
	}
	firstSlot := uint64(0)
	for _, rb := range h.retained {
		if rb.captured.Bank.Slot+1 > firstSlot {
			firstSlot = rb.captured.Bank.Slot + 1
		}
	}
	for bank := range h.streaming {
		if bank.Slot+1 > firstSlot {
			firstSlot = bank.Slot + 1
		}
	}
	h.clearRetained()
	h.hasGapBefore = false
	h.firstServableSlot = firstSlot
	removedAny := false
	for sub := range h.subs {
		if h.removeSubscriberNoRebuild(sub, true) {
			removedAny = true
		}
		sub.finish(&OutOfRangeError{FirstServableSlot: firstSlot, Reason: "replay reset"})
		h.metrics.OutOfRangeRejects.Add(1)
	}
	if removedAny {
		_ = h.rebuildUnion()
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
	}
}

func (h *Hub) pruneRetained() {
	resumeBytes := uint64(h.cfg.ResumeMB) << 20
	removedAny := false
	for len(h.retained) > 0 && (len(h.retained) > h.cfg.ResumeSlots || h.retainedBytes > resumeBytes) {
		head := h.retained[0]
		if head.captured.Bank.Slot+1 > h.firstServableSlot {
			h.firstServableSlot = head.captured.Bank.Slot + 1
		}
		if !head.dead && !head.reachedDurable {
			if !h.hasGapBefore || head.captured.Bank.Slot >= h.lastGapBank.Slot {
				h.hasGapBefore = true
				h.lastGapBank = head.captured.Bank
			}
			for sub, entry := range h.subs {
				if entry.opts.Level <= head.highestLevel {
					continue
				}
				if _, skip := head.skipSubs[sub]; skip {
					continue
				}
				last := sub.lastDeliveredBank()
				if h.removeSubscriberNoRebuild(sub, false) {
					removedAny = true
				}
				sub.finish(&GapError{LastBank: last, Reason: "retained bank evicted before commitment"})
				h.metrics.GapDisconnects.Add(1)
			}
		}
		h.retainedBytes = subSat(h.retainedBytes, head.approxBytes)
		for _, entry := range h.subs {
			delete(entry.seen, head.captured.Bank)
			entry.pruneCompletedThrough(head.captured.Bank.Slot)
		}
		h.retained[0] = nil
		h.retained = h.retained[1:]
	}
	if removedAny {
		_ = h.rebuildUnion()
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
	}
	if len(h.retained) == 0 {
		h.retained = nil
	} else if cap(h.retained) > 64 && cap(h.retained) > 2*len(h.retained) {
		compacted := make([]*retainedBank, len(h.retained), max(len(h.retained)*2, 64))
		copy(compacted, h.retained)
		h.retained = compacted
	}
}

func (h *Hub) activeStreamingSorted() []*streamingState {
	if len(h.streaming) == 0 {
		return nil
	}
	out := make([]*streamingState, 0, len(h.streaming))
	for _, ss := range h.streaming {
		if ss != nil && !ss.dead {
			out = append(out, ss)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].captured.Bank.Slot != out[j].captured.Bank.Slot {
			return out[i].captured.Bank.Slot < out[j].captured.Bank.Slot
		}
		return out[i].captured.Bank.Gen < out[j].captured.Bank.Gen
	})
	return out
}

func (h *Hub) handleSubscribe(req subscribeReq) {
	now := time.Now()
	h.expireGrace(now)

	if len(h.subs) >= h.cfg.MaxSubscribers {
		req.reply <- subscribeResp{err: fmt.Errorf("%w: active=%d limit=%d", ErrTooManySubscribers, len(h.subs), h.cfg.MaxSubscribers)}
		return
	}

	var oldGrace graceLease
	var hadGrace bool
	if req.id != "" {
		oldGrace, hadGrace = h.grace[req.id]
		delete(h.grace, req.id)
	}
	restoreGrace := func() {
		if req.id != "" && hadGrace {
			h.grace[req.id] = oldGrace
		}
	}

	compiled := req.compiled
	if compiled == nil {
		compiled = compileSubscription(req.parts)
	}
	activeStreaming := h.activeStreamingSorted()

	var replayBatches []*Batch
	var replaySeen []BankID
	var replayedStreaming []*streamingState
	var needHistory bool
	var hasLive bool
	var liveMin uint64
	var histProv HistoryProvider
	var entryUnion *UnionFilter

	retainedRange := func() (uint64, uint64) {
		minS, maxS := h.retained[0].captured.Bank.Slot, h.retained[0].captured.Bank.Slot
		for _, rb := range h.retained[1:] {
			s := rb.captured.Bank.Slot
			if s < minS {
				minS = s
			}
			if s > maxS {
				maxS = s
			}
		}
		return minS, maxS
	}

	prepareStreamingPrefix := func(fromSlot uint64) error {
		for _, ss := range activeStreaming {
			if ss.captured.Bank.Slot < fromSlot {
				continue
			}
			if !ss.covers(req.parts) {
				return &OutOfRangeError{
					FirstServableSlot: ss.captured.Bank.Slot + 1,
					Reason:            "requested filter was not active during in-progress streaming slot",
				}
			}
			if req.opts.Level != bankview.Processed {
				continue
			}
			replayBatches = append(replayBatches, compiled.buildStatusBatch(ss.captured, bankview.Processed, SlotCreated, ""))
			if len(ss.captured.Txs) > 0 || len(ss.captured.Accounts) > 0 {
				acctsCopy := slices.Clone(ss.captured.Accounts)
				if len(acctsCopy) > 1 {
					sort.Slice(acctsCopy, func(i, j int) bool {
						return acctsCopy[i].WriteVersion < acctsCopy[j].WriteVersion
					})
				}
				replayBatches = append(replayBatches, compiled.buildStreamingBatch(&CapturedDelta{
					Bank:     ss.captured.Bank,
					Parent:   ss.captured.Parent,
					Txs:      slices.Clone(ss.captured.Txs),
					Accounts: acctsCopy,
					Union:    ss.captured.Union,
				}))
			}
			replaySeen = append(replaySeen, ss.captured.Bank)
			replayedStreaming = append(replayedStreaming, ss)
		}
		return nil
	}

	if req.opts.FromSlot != nil {
		fromSlot := *req.opts.FromSlot
		var minRetained uint64
		if len(h.retained) > 0 {
			minRetained, _ = retainedRange()
		}
		inLive := (len(h.retained) > 0 && fromSlot >= max(minRetained, h.firstServableSlot)) ||
			(len(h.retained) == 0 && len(activeStreaming) > 0 && fromSlot >= max(activeStreaming[0].captured.Bank.Slot, h.firstServableSlot))
		hp := h.HistoryProvider()
		if !inLive && h.cfg.HistoryResume && hp != nil && !h.hasGapBefore {
			if len(h.retained) > 0 {
				hasLive = true
				minS, maxS := retainedRange()
				liveMin = max(minS, h.firstServableSlot)
				uncoveredIdx := -1
				for i, rb := range h.retained {
					if rb.captured.Bank.Slot < liveMin {
						continue
					}
					if !rb.covers(req.parts) {
						uncoveredIdx = i
					}
				}
				if uncoveredIdx >= 0 {
					uncoveredSlot := h.retained[uncoveredIdx].captured.Bank.Slot
					firstCovered := max(maxS+1, uncoveredSlot+1)
					for j := uncoveredIdx + 1; j < len(h.retained); j++ {
						if s := h.retained[j].captured.Bank.Slot; s > uncoveredSlot {
							firstCovered = s
							break
						}
					}
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: &OutOfRangeError{FirstServableSlot: firstCovered, Reason: "requested filter was not active during retained window"}}
					return
				}
				var err error
				replayBatches, replaySeen, err = h.planResume(liveMin, req.opts.Level, req.parts, compiled)
				if err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
				if err := prepareStreamingPrefix(liveMin); err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
			} else if len(activeStreaming) > 0 && !h.hasGapBefore {
				hasLive = true
				liveMin = max(activeStreaming[0].captured.Bank.Slot, h.firstServableSlot)
				if err := prepareStreamingPrefix(liveMin); err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
			}
			var err error
			entryUnion, err = CompilePartsUnion(req.parts, h.cfg.MaxUnionKeys)
			if err != nil {
				restoreGrace()
				req.reply <- subscribeResp{err: err}
				return
			}
			needHistory = true
			histProv = hp
		} else {
			if len(h.retained) == 0 && len(activeStreaming) > 0 {
				minStream := activeStreaming[0].captured.Bank.Slot
				maxStream := activeStreaming[len(activeStreaming)-1].captured.Bank.Slot
				minServable := max(minStream, h.firstServableSlot)
				if h.hasGapBefore && fromSlot <= h.lastGapBank.Slot {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: &OutOfRangeError{FirstServableSlot: minServable, Reason: "capture gap in requested range"}}
					return
				}
				if fromSlot < minServable {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: &OutOfRangeError{FirstServableSlot: minServable, Reason: "no retained banks in resume window"}}
					return
				}
				if fromSlot > maxStream+1 {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: &OutOfRangeError{FirstServableSlot: minServable, Reason: "requested slot is ahead of replay tip"}}
					return
				}
				if err := prepareStreamingPrefix(fromSlot); err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
			} else {
				var err error
				replayBatches, replaySeen, err = h.planResume(fromSlot, req.opts.Level, req.parts, compiled)
				if err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
				if err := prepareStreamingPrefix(fromSlot); err != nil {
					restoreGrace()
					h.metrics.OutOfRangeRejects.Add(1)
					req.reply <- subscribeResp{err: err}
					return
				}
			}
		}
	}

	sub := &Subscription{
		hub:      h,
		id:       req.id,
		ch:       make(chan *Batch),
		maxBytes: uint64(h.cfg.SubscriberQueueMB) << 20,
		notifyCh: make(chan struct{}, 1),
		doneCh:   make(chan struct{}),
		pumpDone: make(chan struct{}),
	}
	entry := &subscriberEntry{
		sub:              sub,
		id:               req.id,
		opts:             req.opts,
		compiled:         compiled,
		seen:             make(map[BankID]struct{}, len(replaySeen)+16),
		ctx:              req.ctx,
		bufferingHistory: needHistory,
	}

	h.subs[sub] = entry
	if err := h.rebuildUnion(); err != nil {
		delete(h.subs, sub)
		restoreGrace()
		req.reply <- subscribeResp{err: err}
		return
	}
	if u := h.union.Load(); u != nil {
		entry.coveredSinceGen = u.Gen()
	}
	h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))

	if needHistory {
		for _, b := range replayBatches {
			entry.histQueueBytes += estimateBatchBytes(b)
		}
		entry.histQueue = replayBatches
		if entry.histQueueBytes > sub.maxBytes && len(entry.histQueue) > 1 {
			h.removeSubscriberNoRebuild(sub, false)
			restoreGrace()
			_ = h.rebuildUnion()
			h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
			req.reply <- subscribeResp{err: ErrSlowConsumer}
			return
		}
	} else {
		// Enqueue any retained banks and in-progress streaming prefixes required for FromSlot resume.
		for i := range replayBatches {
			if !sub.enqueue(replayBatches[i]) {
				h.removeSubscriberNoRebuild(sub, false)
				restoreGrace()
				_ = h.rebuildUnion()
				h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
				req.reply <- subscribeResp{err: ErrSlowConsumer}
				return
			}
		}
	}
	for _, bid := range replaySeen {
		entry.seen[bid] = struct{}{}
	}
	if req.opts.FromSlot != nil {
		for _, ss := range replayedStreaming {
			ss.streamedTo[sub] = struct{}{}
		}
	} else {
		// Fresh live subscriber joining mid-slot must never emit partial streaming
		// deltas or unfinalized/sealed banks whose earlier prefix was not captured for it.
		for _, ss := range activeStreaming {
			ss.skipStream[sub] = struct{}{}
			if !ss.covers(req.parts) {
				ss.skipBank[sub] = struct{}{}
			}
		}
		for _, rb := range h.retained {
			if rb.dead || rb.covers(req.parts) {
				continue
			}
			if rb.skipSubs == nil {
				rb.skipSubs = make(map[*Subscription]struct{})
			}
			rb.skipSubs[sub] = struct{}{}
		}
	}

	go sub.runPump()
	go func() {
		select {
		case <-req.ctx.Done():
			sub.Close()
		case <-sub.doneCh:
		}
	}()

	var liveBridgeParent uint64
	var hasLiveBridgeParent bool
	if needHistory && hasLive {
		recordBridgeParent := func(slot, parent uint64) {
			if slot < liveMin || parent >= liveMin {
				return
			}
			if !hasLiveBridgeParent || parent > liveBridgeParent {
				liveBridgeParent = parent
				hasLiveBridgeParent = true
			}
		}
		for _, rb := range h.retained {
			if rb != nil && !rb.dead {
				recordBridgeParent(rb.captured.Bank.Slot, rb.captured.Parent)
			}
		}
		for _, ss := range activeStreaming {
			recordBridgeParent(ss.captured.Bank.Slot, ss.captured.Parent)
		}
	}

	if needHistory {
		h.histWg.Add(1)
	}
	req.reply <- subscribeResp{
		sub:                 sub,
		needHistory:         needHistory,
		hasLive:             hasLive,
		liveMinSlot:         liveMin,
		liveBridgeParent:    liveBridgeParent,
		hasLiveBridgeParent: hasLiveBridgeParent,
		histProvider:        histProv,
		entryUnion:          entryUnion,
		compiled:            compiled,
	}
}

func (h *Hub) handleSubscribeBatch(reqs []subscribeReq) {
	h.expireGrace(time.Now())

	type pendingSub struct {
		req      subscribeReq
		sub      *Subscription
		entry    *subscriberEntry
		compiled *compiledSub
	}
	pending := make([]pendingSub, 0, len(reqs))

	flushPending := func() {
		if len(pending) == 0 {
			return
		}
		if err := h.rebuildUnion(); err != nil {
			for _, p := range pending {
				delete(h.subs, p.sub)
			}
			for _, p := range pending {
				h.handleSubscribe(p.req)
			}
			pending = pending[:0]
			return
		}
		var unionGen uint64
		if u := h.union.Load(); u != nil {
			unionGen = u.Gen()
		}
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
		activeStreaming := h.activeStreamingSorted()
		for _, p := range pending {
			p.entry.coveredSinceGen = unionGen
			for _, ss := range activeStreaming {
				ss.skipStream[p.sub] = struct{}{}
				if !ss.covers(p.req.parts) {
					ss.skipBank[p.sub] = struct{}{}
				}
			}
			for _, rb := range h.retained {
				if rb.dead || rb.covers(p.req.parts) {
					continue
				}
				if rb.skipSubs == nil {
					rb.skipSubs = make(map[*Subscription]struct{})
				}
				rb.skipSubs[p.sub] = struct{}{}
			}
			go p.sub.runPump()
			go func(ctx context.Context, sub *Subscription) {
				select {
				case <-ctx.Done():
					sub.Close()
				case <-sub.doneCh:
				}
			}(p.req.ctx, p.sub)
			p.req.reply <- subscribeResp{
				sub:      p.sub,
				compiled: p.compiled,
			}
		}
		pending = pending[:0]
	}

	for _, req := range reqs {
		if req.opts.FromSlot != nil || req.id != "" {
			flushPending()
			h.handleSubscribe(req)
			continue
		}
		if err := req.ctx.Err(); err != nil {
			req.reply <- subscribeResp{err: err}
			continue
		}
		if len(h.subs) >= h.cfg.MaxSubscribers {
			flushPending()
			if len(h.subs) >= h.cfg.MaxSubscribers {
				req.reply <- subscribeResp{err: fmt.Errorf("%w: active=%d limit=%d", ErrTooManySubscribers, len(h.subs), h.cfg.MaxSubscribers)}
				continue
			}
		}
		compiled := req.compiled
		if compiled == nil {
			compiled = compileSubscription(req.parts)
		}
		sub := &Subscription{
			hub:      h,
			id:       req.id,
			ch:       make(chan *Batch),
			maxBytes: uint64(h.cfg.SubscriberQueueMB) << 20,
			notifyCh: make(chan struct{}, 1),
			doneCh:   make(chan struct{}),
			pumpDone: make(chan struct{}),
		}
		entry := &subscriberEntry{
			sub:      sub,
			id:       req.id,
			opts:     req.opts,
			compiled: compiled,
			seen:     make(map[BankID]struct{}, 16),
			ctx:      req.ctx,
		}
		h.subs[sub] = entry
		pending = append(pending, pendingSub{
			req:      req,
			sub:      sub,
			entry:    entry,
			compiled: compiled,
		})
	}
	flushPending()
}

func (h *Hub) handleHistFinish(req histFinishReq) {
	entry, ok := h.subs[req.sub]
	if !ok {
		return
	}
	if req.err != nil {
		last := entry.sub.lastDeliveredBank()
		h.removeSubscriberLocked(entry.sub, false)
		if errors.Is(req.err, ErrSlowConsumer) {
			if entry.sub.Err() == nil || errors.Is(entry.sub.Err(), ErrSlowConsumer) {
				entry.sub.finish(&SlowConsumerError{LastBank: last})
				h.metrics.SlowDisconnects.Add(1)
			}
		} else {
			entry.sub.finish(&GapError{LastBank: last, Reason: req.err.Error()})
			h.metrics.GapDisconnects.Add(1)
		}
		return
	}
	queued := entry.histQueue
	entry.histQueue = nil
	entry.histQueueBytes = 0
	entry.bufferingHistory = false
	gapSlot := entry.histGapMinSlot
	entry.histGapMinSlot = 0
	if gapSlot > req.lastEnd {
		last := entry.sub.lastDeliveredBank()
		h.removeSubscriberLocked(entry.sub, false)
		entry.sub.finish(&GapError{LastBank: last, Reason: "gap between persisted history and live replay"})
		h.metrics.GapDisconnects.Add(1)
		return
	}
	checkedBridge := false
	for _, b := range queued {
		if b.Bank.Slot <= req.lastEnd {
			continue
		}
		if !checkedBridge {
			checkedBridge = true
			if b.Slot.Parent > req.lastEnd {
				last := entry.sub.lastDeliveredBank()
				h.removeSubscriberLocked(entry.sub, false)
				entry.sub.finish(&GapError{LastBank: last, Reason: "gap between persisted history and live replay"})
				h.metrics.GapDisconnects.Add(1)
				return
			}
		}
		if !entry.sub.enqueue(b) {
			h.removeSubscriberLocked(entry.sub, true)
			if errors.Is(entry.sub.Err(), ErrSlowConsumer) {
				h.metrics.SlowDisconnects.Add(1)
			}
			return
		}
	}
}

func (h *Hub) planResume(fromSlot uint64, level bankview.Level, parts map[string]Filter, compiled *compiledSub) ([]*Batch, []BankID, error) {
	if len(h.retained) == 0 {
		first := h.firstServableSlot
		return nil, nil, &OutOfRangeError{FirstServableSlot: first, Reason: "no retained banks in resume window"}
	}
	headSlot, tailSlot := h.retained[0].captured.Bank.Slot, h.retained[0].captured.Bank.Slot
	for _, rb := range h.retained[1:] {
		s := rb.captured.Bank.Slot
		if s < headSlot {
			headSlot = s
		}
		if s > tailSlot {
			tailSlot = s
		}
	}
	minServable := max(headSlot, h.firstServableSlot)
	if h.hasGapBefore && fromSlot <= h.lastGapBank.Slot {
		return nil, nil, &OutOfRangeError{FirstServableSlot: minServable, Reason: "capture gap in requested range"}
	}
	if fromSlot < minServable {
		return nil, nil, &OutOfRangeError{FirstServableSlot: minServable, Reason: "requested slot evicted from resume window"}
	}
	maxTipSlot := tailSlot
	for _, ss := range h.streaming {
		if ss != nil && !ss.dead && ss.captured.Bank.Slot > maxTipSlot {
			maxTipSlot = ss.captured.Bank.Slot
		}
	}
	if fromSlot > maxTipSlot+1 {
		return nil, nil, &OutOfRangeError{FirstServableSlot: minServable, Reason: "requested slot is ahead of replay tip"}
	}
	// Check that every retained bank in [fromSlot, tip] was captured with union
	// coverage for all requested parts.
	firstCovered := tailSlot + 1
	uncoveredIdx := -1
	for i, rb := range h.retained {
		if rb.captured.Bank.Slot < fromSlot {
			continue
		}
		if !rb.covers(parts) {
			uncoveredIdx = i
		}
	}
	if uncoveredIdx >= 0 {
		uncoveredSlot := h.retained[uncoveredIdx].captured.Bank.Slot
		firstCovered = max(tailSlot+1, uncoveredSlot+1)
		for j := uncoveredIdx + 1; j < len(h.retained); j++ {
			if s := h.retained[j].captured.Bank.Slot; s > uncoveredSlot {
				firstCovered = s
				break
			}
		}
		return nil, nil, &OutOfRangeError{FirstServableSlot: firstCovered, Reason: "requested filter was not active during retained window"}
	}

	if compiled == nil {
		compiled = compileSubscription(parts)
	}
	var batches []*Batch
	var seen []BankID
	for _, rb := range h.retained {
		if rb.captured.Bank.Slot < fromSlot {
			continue
		}
		if rb.highestLevel < level {
			continue
		}
		status := statusForLevel(level)
		if rb.dead && level == bankview.Processed {
			cb, berr := rb.bankForBuild()
			if berr != nil {
				return nil, nil, &GapError{LastBank: rb.captured.Bank, Reason: berr.Error()}
			}
			batches = append(batches, compiled.buildBatch(cb, bankview.Processed, SlotProcessed, ""))
			batches = append(batches, compiled.buildStatusBatch(rb.captured, bankview.Processed, SlotDead, rb.deadReason))
			continue
		}
		if rb.dead {
			continue
		}
		// Deliver the bank once at the subscriber's requested level, then emit
		// any higher transitions already reached.
		cb, berr := rb.bankForBuild()
		if berr != nil {
			return nil, nil, &GapError{LastBank: rb.captured.Bank, Reason: berr.Error()}
		}
		batches = append(batches, compiled.buildBatch(cb, level, status, ""))
		seen = append(seen, rb.captured.Bank)
		if level < bankview.Notarized && rb.reachedNotarized && !rb.reachedFinalized {
			batches = append(batches, compiled.buildStatusBatch(rb.captured, bankview.Notarized, SlotNotarized, ""))
		}
		if level < bankview.Finalized && rb.reachedFinalized {
			bFin := compiled.buildStatusBatch(rb.captured, bankview.Finalized, SlotFinalized, "")
			if level < bankview.Notarized {
				bFin.ImpliedConfirmed = true
			}
			batches = append(batches, bFin)
		}
		if level < bankview.Durable && rb.reachedDurable {
			batches = append(batches, compiled.buildStatusBatch(rb.captured, bankview.Durable, SlotDurable, ""))
		}
	}
	return batches, seen, nil
}

func statusForLevel(level bankview.Level) SlotStatus {
	switch level {
	case bankview.Processed:
		return SlotProcessed
	case bankview.Notarized:
		return SlotNotarized
	case bankview.Finalized:
		return SlotFinalized
	case bankview.Durable:
		return SlotDurable
	default:
		return SlotProcessed
	}
}

func (h *Hub) handleUpdateFilters(req updateFilterReq) {
	entry, ok := h.subs[req.sub]
	if !ok {
		req.reply <- ErrHubClosed
		return
	}
	if entry.bufferingHistory {
		req.reply <- fmt.Errorf("%w: cannot update filters while history replay is in progress", ErrInvalidFilter)
		return
	}
	oldCompiled := entry.compiled
	oldPrev := entry.prevCompiled
	oldCov := entry.coveredSinceGen
	oldPrevCov := entry.prevCoveredSinceGen
	entry.prevCompiled = oldCompiled
	entry.prevCoveredSinceGen = oldCov
	if req.compiled != nil {
		entry.compiled = req.compiled
	} else {
		entry.compiled = compileSubscription(req.parts)
	}
	if err := h.rebuildUnion(); err != nil {
		entry.compiled = oldCompiled
		entry.prevCompiled = oldPrev
		entry.coveredSinceGen = oldCov
		entry.prevCoveredSinceGen = oldPrevCov
		req.reply <- err
		return
	}
	if u := h.union.Load(); u != nil {
		entry.coveredSinceGen = u.Gen()
	}
	h.metrics.FilterUpdates.Add(1)
	req.reply <- nil
}

func (h *Hub) handleUpdateFiltersBatch(reqs []updateFilterReq) {
	type pendingUpd struct {
		req         updateFilterReq
		entry       *subscriberEntry
		oldCompiled *compiledSub
		oldPrev     *compiledSub
		oldCov      uint64
		oldPrevCov  uint64
	}
	pending := make([]pendingUpd, 0, len(reqs))
	seen := make(map[*Subscription]struct{}, len(reqs))

	flushPending := func() {
		if len(pending) == 0 {
			return
		}
		if err := h.rebuildUnion(); err != nil {
			for i := len(pending) - 1; i >= 0; i-- {
				p := pending[i]
				p.entry.compiled = p.oldCompiled
				p.entry.prevCompiled = p.oldPrev
				p.entry.coveredSinceGen = p.oldCov
				p.entry.prevCoveredSinceGen = p.oldPrevCov
			}
			for _, p := range pending {
				h.handleUpdateFilters(p.req)
			}
			pending = pending[:0]
			clear(seen)
			return
		}
		var unionGen uint64
		if u := h.union.Load(); u != nil {
			unionGen = u.Gen()
		}
		for _, p := range pending {
			p.entry.coveredSinceGen = unionGen
			h.metrics.FilterUpdates.Add(1)
			p.req.reply <- nil
		}
		pending = pending[:0]
		clear(seen)
	}

	for _, req := range reqs {
		if _, dup := seen[req.sub]; dup {
			flushPending()
		}
		entry, ok := h.subs[req.sub]
		if !ok {
			req.reply <- ErrHubClosed
			continue
		}
		if entry.bufferingHistory {
			req.reply <- fmt.Errorf("%w: cannot update filters while history replay is in progress", ErrInvalidFilter)
			continue
		}
		p := pendingUpd{
			req:         req,
			entry:       entry,
			oldCompiled: entry.compiled,
			oldPrev:     entry.prevCompiled,
			oldCov:      entry.coveredSinceGen,
			oldPrevCov:  entry.prevCoveredSinceGen,
		}
		entry.prevCompiled = entry.compiled
		entry.prevCoveredSinceGen = entry.coveredSinceGen
		if req.compiled != nil {
			entry.compiled = req.compiled
		} else {
			entry.compiled = compileSubscription(req.parts)
		}
		seen[req.sub] = struct{}{}
		pending = append(pending, p)
	}
	flushPending()
}

func subSat(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return 0
}

func (h *Hub) handleUnsubscribeBatch(reqs []unsubReq) {
	removed := false
	for _, r := range reqs {
		if h.removeSubscriberNoRebuild(r.sub, true) {
			removed = true
		}
	}
	if removed {
		_ = h.rebuildUnion()
		h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
	}
}

func (h *Hub) removeSubscriberLocked(sub *Subscription, retainGrace bool) {
	if !h.removeSubscriberNoRebuild(sub, retainGrace) {
		return
	}
	_ = h.rebuildUnion()
	h.metrics.ActiveSubscribers.Store(int64(len(h.subs)))
}

func (h *Hub) removeSubscriberNoRebuild(sub *Subscription, retainGrace bool) bool {
	entry, ok := h.subs[sub]
	if !ok {
		return false
	}
	delete(h.subs, sub)
	for _, ss := range h.streaming {
		if ss == nil {
			continue
		}
		delete(ss.streamedTo, sub)
		delete(ss.skipStream, sub)
		delete(ss.skipBank, sub)
	}
	for _, rb := range h.retained {
		if len(rb.skipSubs) > 0 {
			delete(rb.skipSubs, sub)
		}
	}
	if retainGrace && !entry.bufferingHistory && entry.id != "" && h.cfg.ResumeGrace > 0 {
		h.recordGraceLease(entry.id, cloneParts(entry.compiled.parts), time.Now().Add(h.cfg.ResumeGrace))
	}
	return true
}

func graceTenantPrefix(id string) string {
	if !strings.HasPrefix(id, "grpc:") {
		return ""
	}
	rest := strings.TrimPrefix(id, "grpc:")
	if idx := strings.IndexByte(rest, ':'); idx > 0 {
		return id[:5+idx+1]
	}
	return "grpc:"
}

func (h *Hub) recordGraceLease(id string, parts map[string]Filter, expires time.Time) {
	if _, exists := h.grace[id]; !exists {
		if tenant := graceTenantPrefix(id); tenant != "" {
			var oldestID string
			var oldestExp time.Time
			tenantCount := 0
			for gid, g := range h.grace {
				if graceTenantPrefix(gid) != tenant {
					continue
				}
				tenantCount++
				if oldestID == "" || g.expires.Before(oldestExp) {
					oldestID = gid
					oldestExp = g.expires
				}
			}
			if tenantCount >= maxGracePerTenant && oldestID != "" {
				delete(h.grace, oldestID)
			}
		}
		if len(h.grace) >= maxGraceEntries {
			var oldestID string
			var oldestExp time.Time
			for gid, g := range h.grace {
				if oldestID == "" || g.expires.Before(oldestExp) {
					oldestID = gid
					oldestExp = g.expires
				}
			}
			if oldestID != "" {
				delete(h.grace, oldestID)
			}
		}
	}
	h.grace[id] = graceLease{
		parts:   parts,
		expires: expires,
	}
}

func (h *Hub) expireGrace(now time.Time) {
	changed := false
	for id, g := range h.grace {
		if !now.Before(g.expires) {
			delete(h.grace, id)
			changed = true
		}
	}
	if changed {
		_ = h.rebuildUnion()
	}
}

func (h *Hub) rebuildUnion() error {
	compileWithGrace := func(skip map[string]struct{}) (*UnionFilter, error) {
		compiledSubs := make([]*compiledSub, 0, len(h.subs))
		for _, entry := range h.subs {
			compiledSubs = append(compiledSubs, entry.compiled)
		}
		var graceParts []map[string]Filter
		if len(h.grace) > 0 {
			graceParts = make([]map[string]Filter, 0, len(h.grace))
			for id, g := range h.grace {
				if _, drop := skip[id]; drop {
					continue
				}
				graceParts = append(graceParts, g.parts)
			}
		}
		gen := h.unionGen.Add(1)
		return compileUnionFromCompiled(gen, compiledSubs, graceParts, h.cfg.MaxUnionKeys)
	}
	u, err := compileWithGrace(nil)
	if err != nil && errors.Is(err, ErrFilterLimit) && len(h.grace) > 0 {
		type graceKeyTime struct {
			id      string
			expires time.Time
		}
		keys := make([]graceKeyTime, 0, len(h.grace))
		for id, g := range h.grace {
			keys = append(keys, graceKeyTime{id: id, expires: g.expires})
		}
		sort.Slice(keys, func(i, j int) bool {
			return keys[i].expires.Before(keys[j].expires)
		})
		// Trial-evict without mutating h.grace so a rejected request never wipes
		// unrelated tenants' ResumeGrace leases. First check evicting all grace
		// leases in O(1); if that fits, binary-search the smallest prefix in
		// O(log G) calls instead of O(G).
		skipPrefix := func(k int) map[string]struct{} {
			m := make(map[string]struct{}, k)
			for i := 0; i < k; i++ {
				m[keys[i].id] = struct{}{}
			}
			return m
		}
		if uAll, errAll := compileWithGrace(skipPrefix(len(keys))); errAll == nil {
			lo, hi := 1, len(keys)
			bestU := uAll
			for lo < hi {
				mid := lo + (hi-lo)/2
				if uMid, errMid := compileWithGrace(skipPrefix(mid)); errMid == nil {
					bestU = uMid
					hi = mid
				} else {
					lo = mid + 1
				}
			}
			for i := 0; i < hi; i++ {
				delete(h.grace, keys[i].id)
			}
			u = bestU
			err = nil
		}
	}
	if err != nil {
		return err
	}
	wantFirstShred := false
	for _, entry := range h.subs {
		if entry.opts.Level == bankview.Processed && entry.compiled.wantPreSlotSignals {
			wantFirstShred = true
			break
		}
	}
	h.hasFirstShredSub.Store(wantFirstShred)
	h.router = buildHubRouter(h.subs, u)
	if h.router == nil {
		h.routerScratch = routerScratch{}
	}
	h.metrics.UnionKeys.Store(int64(u.TotalKeys()))
	h.union.Store(u)
	return nil
}
