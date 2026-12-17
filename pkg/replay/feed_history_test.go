package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFeedHistoryProviderRangeAndSlotsBounds(t *testing.T) {
	ctx := t.Context()

	var nilProv *FeedHistoryProvider
	_, _, ok, err := nilProv.Range(ctx)
	require.NoError(t, err)
	assert.False(t, ok)
	_, err = nilProv.Slots(ctx, 1, 2)
	require.ErrorIs(t, err, ErrSlotNotCheckpointed)

	hub := feed.NewHub(feed.DefaultConfig())
	defer hub.Close()
	assert.Nil(t, NewFeedHistoryProvider(hub, nil))

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	store, err := history.Open(filepath.Join(dir, "history"), history.Options{SegmentChunks: 64})
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	require.NoError(t, db.SetHistory(store))

	q := &CheckpointQuerier{DB: db, ShredDir: filepath.Join(dir, "shreds")}
	prov := NewFeedHistoryProvider(hub, q)
	require.NotNil(t, prov)

	// Empty store/shreddir has no replayable range yet.
	_, _, ok, err = prov.Range(ctx)
	require.NoError(t, err)
	assert.False(t, ok)

	bank := &history.BankData{
		Slots: []history.SlotBank{
			{Slot: 100, Parent: 0, BlockHeight: 49, LamportsPerSignature: 5000},
			{Slot: 101, Parent: 100, BlockHeight: 50, LamportsPerSignature: 5000},
			{Slot: 103, Parent: 101, BlockHeight: 51, LamportsPerSignature: 5000},
		},
		Top: &history.ChunkBank{Slot: 103, AccountsLtHash: make([]byte, 2048), RecentBlockhashes: []history.BlockhashFee{{LamportsPerSignature: 5000}}},
	}
	require.NoError(t, store.AppendKeys(100, 103, nil, bank))
	slots, err := prov.Slots(ctx, 100, 103)
	require.NoError(t, err)
	assert.Equal(t, []uint64{100, 101, 103}, slots)

	// History captures partition WriteVersion under (slot << 20) | seq cleanly distinct
	// from live captures under (1 << 62) | globalSeq.
	uHist, err := feed.CompilePartsUnion(map[string]feed.Filter{"s": {Slots: true}}, 100)
	require.NoError(t, err)
	histCap := openFeedBlockCaptureWithHub(hub, uHist, 103, 101, 0, true)
	histCap.historyMode = true
	liveCap := openFeedBlockCaptureWithHub(hub, uHist, 104, 103, 0, false)
	assert.Equal(t, uint64(103<<20)|1, histCap.nextWriteVersion())
	assert.GreaterOrEqual(t, liveCap.nextWriteVersion(), uint64(1)<<62)
}

func TestConfigureBlockFromParentPrivateReplayNoPanicWithoutLeader(t *testing.T) {
	prevManage := global.ManageLeaderSchedule()
	global.SetManageLeaderSchedule(true)
	t.Cleanup(func() { global.SetManageLeaderSchedule(prevManage) })

	// Private historical replay must never panic the node if an epoch's leader
	// schedule is unavailable; it must return a typed error cleanly.
	es := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000}
	parentCtx := &sealevel.SlotCtx{
		Slot:          479618848,
		Epoch:         es.GetEpoch(479618848),
		FinalBankhash: make([]byte, 32),
	}
	blk := &b.Block{
		Slot:          479618849,
		PrivateReplay: true,
	}
	err := configureBlockFromParent(blk, parentCtx, es, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unable to find leader for slot 479618849")
	_ = solana.PublicKey{}
}
