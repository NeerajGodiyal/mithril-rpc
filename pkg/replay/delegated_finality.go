package replay

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/rpcclient"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/gorilla/websocket"
)

const (
	delegatedWSFreshThreshold = 1500 * time.Millisecond
	delegatedHTTPPollInterval = 400 * time.Millisecond
	delegatedHTTPTimeout      = 3 * time.Second
	delegatedWSDialTimeout    = 3 * time.Second
	delegatedWSReadTimeout    = 30 * time.Second
	delegatedWSPingInterval   = 12 * time.Second
	delegatedWSMaxReadBytes   = 1 << 20 // 1 MiB cap on incoming JSON-RPC WS frames
	delegatedConfHashRingCap  = 64
)

// delegatedFinalityWatcher tracks cluster finalized slots and cryptographically
// verified (slot, blockhash) optimistically-confirmed banks off the hot replay
// goroutine via WebSocket push (rootSubscribe / slotsUpdatesSubscribe) paired
// with lightweight getLatestBlockhash(confirmed) verification and HTTP fallback.
type delegatedFinalityWatcher struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup

	rpcs             []*rpcclient.RpcClient
	wsURLs           []string
	finalized        atomic.Uint64
	confirmed        atomic.Uint64
	wsFinalizedAt    atomic.Int64
	wsConfirmedAt    atomic.Int64
	httpPollInterval time.Duration
	verifyConfCh     chan struct{}

	confMu        sync.RWMutex
	confSlot      uint64
	confBlockhash solana.Hash
	confHashes    map[uint64]solana.Hash
	confOrder     []uint64

	onConfirmed  atomic.Pointer[func(uint64, solana.Hash)]
	cbMu         sync.Mutex
	notifiedConf uint64
}

// SetOnConfirmed registers a non-blocking callback invoked when a verified
// (slot, blockhash) pair advances cluster optimistic confirmation.
func (w *delegatedFinalityWatcher) SetOnConfirmed(fn func(uint64, solana.Hash)) {
	if w == nil {
		return
	}
	if fn == nil {
		w.onConfirmed.Store(nil)
		return
	}
	w.onConfirmed.Store(&fn)
}

func newDelegatedFinalityWatcher(ctx context.Context, primary *rpcclient.RpcClient, backups []string, onConfirmed ...func(uint64, solana.Hash)) *delegatedFinalityWatcher {
	if ctx == nil {
		ctx = context.Background()
	}
	wctx, cancel := context.WithCancel(ctx)
	w := &delegatedFinalityWatcher{
		cancel:           cancel,
		httpPollInterval: delegatedHTTPPollInterval,
		verifyConfCh:     make(chan struct{}, 1),
		confHashes:       make(map[uint64]solana.Hash, delegatedConfHashRingCap),
	}
	if len(onConfirmed) > 0 && onConfirmed[0] != nil {
		w.SetOnConfirmed(onConfirmed[0])
	}
	if primary != nil {
		w.rpcs = append(w.rpcs, primary)
		if ws := httpToWSURL(primary.Endpoint()); ws != "" {
			w.wsURLs = append(w.wsURLs, ws)
		}
	}
	for _, ep := range backups {
		if ep == "" {
			continue
		}
		w.rpcs = append(w.rpcs, rpcclient.NewRpcClient(ep))
		if ws := httpToWSURL(ep); ws != "" {
			w.wsURLs = append(w.wsURLs, ws)
		}
	}
	if len(w.wsURLs) > 0 {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.runWSLoop(wctx)
		}()
	}
	if len(w.rpcs) > 0 {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.runHTTPLoop(wctx)
		}()
	}
	return w
}

// Finalized returns the highest cluster finalized slot observed monotonically.
func (w *delegatedFinalityWatcher) Finalized() uint64 {
	if w == nil {
		return 0
	}
	return w.finalized.Load()
}

// Confirmed returns the highest cryptographically verified confirmed slot.
func (w *delegatedFinalityWatcher) Confirmed() uint64 {
	if w == nil {
		return 0
	}
	return w.confirmed.Load()
}

// ConfirmedWithHash returns the latest verified (slot, blockhash) confirmed by
// the cluster.
func (w *delegatedFinalityWatcher) ConfirmedWithHash() (uint64, solana.Hash) {
	if w == nil {
		return 0, solana.Hash{}
	}
	w.confMu.RLock()
	slot, bh := w.confSlot, w.confBlockhash
	w.confMu.RUnlock()
	return slot, bh
}

// ConfirmedHashForSlot returns the verified cluster blockhash for slot if it is
// in the recent confirmed ring.
func (w *delegatedFinalityWatcher) ConfirmedHashForSlot(slot uint64) (solana.Hash, bool) {
	if w == nil || slot == 0 {
		return solana.Hash{}, false
	}
	w.confMu.RLock()
	bh, ok := w.confHashes[slot]
	w.confMu.RUnlock()
	return bh, ok
}

// Close cancels background watchers and waits for goroutines to exit.
func (w *delegatedFinalityWatcher) Close() {
	if w == nil {
		return
	}
	w.cancel()
	w.wg.Wait()
}

func (w *delegatedFinalityWatcher) notifyConfirmed(slot uint64, blockhash solana.Hash) {
	if slot == 0 || blockhash == (solana.Hash{}) {
		return
	}
	cb := w.onConfirmed.Load()
	if cb == nil || *cb == nil {
		return
	}
	w.cbMu.Lock()
	if slot > w.notifiedConf {
		w.notifiedConf = slot
		(*cb)(slot, blockhash)
	}
	w.cbMu.Unlock()
}

func (w *delegatedFinalityWatcher) advanceFinalized(slot uint64) {
	advanceAtomicMax(&w.finalized, slot)
}

func (w *delegatedFinalityWatcher) advanceConfirmed(slot uint64, blockhash solana.Hash) {
	if slot == 0 || blockhash == (solana.Hash{}) {
		return
	}
	w.confMu.Lock()
	if w.confHashes == nil {
		w.confHashes = make(map[uint64]solana.Hash, delegatedConfHashRingCap)
	}
	if _, exists := w.confHashes[slot]; !exists {
		w.confOrder = append(w.confOrder, slot)
		if len(w.confOrder) > delegatedConfHashRingCap {
			delete(w.confHashes, w.confOrder[0])
			w.confOrder = w.confOrder[1:]
		}
	}
	w.confHashes[slot] = blockhash
	advanced := slot > w.confSlot
	if advanced {
		w.confSlot = slot
		w.confBlockhash = blockhash
	}
	w.confMu.Unlock()

	if advanceAtomicMax(&w.confirmed, slot) || advanced {
		w.notifyConfirmed(slot, blockhash)
	}
}

func (w *delegatedFinalityWatcher) wantConfirmed() bool {
	return w.onConfirmed.Load() != nil || FeedHub() != nil || FeedBankViews() != nil
}

func (w *delegatedFinalityWatcher) triggerConfirmedVerify() {
	if w.verifyConfCh == nil || !w.wantConfirmed() {
		return
	}
	select {
	case w.verifyConfCh <- struct{}{}:
	default:
	}
}

func advanceAtomicMax(target *atomic.Uint64, val uint64) bool {
	for {
		cur := target.Load()
		if val <= cur {
			return false
		}
		if target.CompareAndSwap(cur, val) {
			return true
		}
	}
}

func httpToWSURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return ""
	}
	return u.String()
}

func (w *delegatedFinalityWatcher) runWSLoop(ctx context.Context) {
	idx := 0
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		wsURL := w.wsURLs[idx%len(w.wsURLs)]
		idx++
		hadMsg := w.consumeWS(ctx, wsURL)
		if ctx.Err() != nil {
			return
		}
		if hadMsg {
			backoff = 250 * time.Millisecond
		} else {
			backoff = min(backoff*2, 5*time.Second)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (w *delegatedFinalityWatcher) consumeWS(ctx context.Context, wsURL string) bool {
	dialer := websocket.Dialer{HandshakeTimeout: delegatedWSDialTimeout}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return false
	}
	conn.SetReadLimit(delegatedWSMaxReadBytes)
	doneClose := make(chan struct{})
	pingDone := make(chan struct{})
	defer func() {
		_ = conn.Close()
		close(doneClose)
		<-pingDone
	}()
	go func() {
		defer close(pingDone)
		pingTicker := time.NewTicker(delegatedWSPingInterval)
		defer pingTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				_ = conn.Close()
				return
			case <-doneClose:
				return
			case <-pingTicker.C:
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(delegatedWSDialTimeout))
			}
		}
	}()

	_ = conn.SetWriteDeadline(time.Now().Add(delegatedWSDialTimeout))
	if err := conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "rootSubscribe"}); err != nil {
		return false
	}
	// Best-effort optimisticConfirmation wakeups; each notification triggers a
	// coalesced getLatestBlockhash(confirmed) verification so bare slot numbers
	// can never promote a minority fork.
	_ = conn.SetWriteDeadline(time.Now().Add(delegatedWSDialTimeout))
	_ = conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "slotsUpdatesSubscribe"})

	hadMsg := false
	for {
		_ = conn.SetReadDeadline(time.Now().Add(delegatedWSReadTimeout))
		_, payload, rerr := conn.ReadMessage()
		if rerr != nil {
			return hadMsg
		}
		hadMsg = w.handleWSMessage(payload) || hadMsg
	}
}

type wsNotificationMsg struct {
	Method string `json:"method"`
	Params *struct {
		Result json.RawMessage `json:"result"`
	} `json:"params"`
}

func (w *delegatedFinalityWatcher) handleWSMessage(payload []byte) bool {
	var msg wsNotificationMsg
	if err := json.Unmarshal(payload, &msg); err != nil || msg.Params == nil || len(msg.Params.Result) == 0 {
		return false
	}
	nowNano := time.Now().UnixNano()
	switch msg.Method {
	case "rootNotification":
		var slot uint64
		if err := json.Unmarshal(msg.Params.Result, &slot); err == nil && slot > 0 {
			w.advanceFinalized(slot)
			w.wsFinalizedAt.Store(nowNano)
			return true
		}
	case "slotsUpdatesNotification":
		var upd struct {
			Type string `json:"type"`
			Slot uint64 `json:"slot"`
		}
		if err := json.Unmarshal(msg.Params.Result, &upd); err == nil && upd.Slot > 0 {
			switch upd.Type {
			case "optimisticConfirmation":
				w.wsConfirmedAt.Store(nowNano)
				w.triggerConfirmedVerify()
				return true
			case "root":
				w.advanceFinalized(upd.Slot)
				w.wsFinalizedAt.Store(nowNano)
				return true
			}
		}
	}
	return false
}

func (w *delegatedFinalityWatcher) runHTTPLoop(ctx context.Context) {
	pollConfirmed := func(c *rpcclient.RpcClient) {
		if ctx.Err() != nil {
			return
		}
		if slot, bh, err := c.GetLatestBlockhashWithContext(ctx, delegatedHTTPTimeout, rpc.CommitmentConfirmed); err == nil && slot > 0 && bh != (solana.Hash{}) {
			w.advanceConfirmed(slot, bh)
		}
	}
	pollOnce := func(idx int) {
		if ctx.Err() != nil {
			return
		}
		c := w.rpcs[idx%len(w.rpcs)]
		now := time.Now()
		if now.UnixNano()-w.wsFinalizedAt.Load() > delegatedWSFreshThreshold.Nanoseconds() {
			if fin, err := c.GetSlotWithContextAndCommitment(ctx, delegatedHTTPTimeout, rpc.CommitmentFinalized); err == nil && fin > 0 {
				w.advanceFinalized(fin)
			}
		}
		if ctx.Err() != nil {
			return
		}
		if w.wantConfirmed() && now.UnixNano()-w.wsConfirmedAt.Load() > delegatedWSFreshThreshold.Nanoseconds() {
			pollConfirmed(c)
		}
	}

	idx := 0
	pollOnce(idx)
	ticker := time.NewTicker(w.httpPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.verifyConfCh:
			pollConfirmed(w.rpcs[idx%len(w.rpcs)])
		case <-ticker.C:
			idx++
			pollOnce(idx)
		}
	}
}
