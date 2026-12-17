package replay

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/rpcclient"
	"github.com/gagliardetto/solana-go"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func TestDelegatedFinalityWatcherWSPushAndHTTPFallback(t *testing.T) {
	var httpFinalized atomic.Uint64
	httpFinalized.Store(100)
	var httpConfirmed atomic.Uint64
	httpConfirmed.Store(150)
	bh150 := solana.Hash{0x15, 0x01}
	bh205 := solana.Hash{0x20, 0x05}
	var currentBH atomic.Value
	currentBH.Store(bh150)

	var wsCount atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			if wsCount.Add(1) > 1 {
				http.Error(w, "ws offline", http.StatusServiceUnavailable)
				return
			}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			for i := 0; i < 2; i++ {
				_, _, err := conn.ReadMessage()
				if err != nil {
					return
				}
			}
			_ = conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 1, "result": 1})
			_ = conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 2, "result": 2})
			_ = conn.WriteJSON(map[string]any{
				"jsonrpc": "2.0",
				"method":  "slotsUpdatesNotification",
				"params": map[string]any{
					"subscription": 2,
					"result":       map[string]any{"type": "optimisticConfirmation", "slot": 150},
				},
			})
			_ = conn.WriteJSON(map[string]any{
				"jsonrpc": "2.0",
				"method":  "rootNotification",
				"params": map[string]any{
					"subscription": 1,
					"result":       120,
				},
			})
			time.Sleep(250 * time.Millisecond)
			return
		}
		var req struct {
			ID     any               `json:"id"`
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Method == "getLatestBlockhash" {
			bh := currentBH.Load().(solana.Hash)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"context": map[string]any{"slot": httpConfirmed.Load()},
					"value": map[string]any{
						"blockhash":            bh.String(),
						"lastValidBlockHeight": 999,
					},
				},
			})
			return
		}
		slot := httpFinalized.Load()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  slot,
		})
	}))
	defer srv.Close()

	var notifiedSlot atomic.Uint64
	w := newDelegatedFinalityWatcher(context.Background(), rpcclient.NewRpcClient(srv.URL), nil, func(slot uint64, bh solana.Hash) {
		if bh != (solana.Hash{}) {
			notifiedSlot.Store(slot)
		}
	})
	defer w.Close()

	require.Eventually(t, func() bool {
		slot, bh := w.ConfirmedWithHash()
		return w.Finalized() >= 120 && slot == 150 && bh == bh150 && notifiedSlot.Load() == 150
	}, 2*time.Second, 10*time.Millisecond)
	gotBH, ok := w.ConfirmedHashForSlot(150)
	require.True(t, ok)
	require.Equal(t, bh150, gotBH)

	// Confirm monotonicity when HTTP returns older slot 100.
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, uint64(120), w.Finalized())
	require.Equal(t, uint64(150), w.Confirmed())

	// Advance HTTP fallback after WS disconnects cleanly.
	httpFinalized.Store(200)
	httpConfirmed.Store(205)
	currentBH.Store(bh205)
	require.Eventually(t, func() bool {
		slot, bh := w.ConfirmedWithHash()
		return w.Finalized() >= 200 && slot == 205 && bh == bh205
	}, 4*time.Second, 25*time.Millisecond)
}

func TestDelegatedFinalityOnConfirmedPushCallback(t *testing.T) {
	w := &delegatedFinalityWatcher{}
	type ev struct {
		slot uint64
		bh   solana.Hash
	}
	var pushed []ev
	w.SetOnConfirmed(func(slot uint64, bh solana.Hash) {
		pushed = append(pushed, ev{slot: slot, bh: bh})
	})
	bh500 := solana.Hash{0x50}
	bh505 := solana.Hash{0x55}
	w.advanceConfirmed(500, solana.Hash{}) // empty blockhash: must fail closed
	w.advanceConfirmed(500, bh500)
	w.advanceConfirmed(499, solana.Hash{0x49}) // stale: must not fire
	w.advanceConfirmed(500, bh500)             // duplicate: must not fire
	w.advanceFinalized(505)                    // bare finalized slot must NOT fire unverified onConfirmed
	w.advanceConfirmed(505, bh505)
	require.Equal(t, []ev{{slot: 500, bh: bh500}, {slot: 505, bh: bh505}}, pushed)
	require.Equal(t, uint64(505), w.Confirmed())
	require.Equal(t, uint64(505), w.Finalized())
	gotBH, ok := w.ConfirmedHashForSlot(505)
	require.True(t, ok)
	require.Equal(t, bh505, gotBH)
}
