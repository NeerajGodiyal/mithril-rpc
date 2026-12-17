package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestEmptyTxAndBlocksFilterIncludeVotesByDefault(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)

	srv, err := NewServer(hub, nil, Config{Listen: "127.0.0.1:0", PingInterval: -1})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := geyserpb.NewGeyserClient(conn)

	// 1. Empty transactions + transactions_status + blocks filters (vote == nil) must receive BOTH vote and non-vote txs.
	streamAll, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, streamAll.Send(&geyserpb.SubscribeRequest{
		Transactions:       map[string]*geyserpb.SubscribeRequestFilterTransactions{"all": {}},
		TransactionsStatus: map[string]*geyserpb.SubscribeRequestFilterTransactions{"st": {}},
		Blocks:             map[string]*geyserpb.SubscribeRequestFilterBlocks{"blk": {}},
		Ping:               &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	upd, err := streamAll.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(1), upd.GetPong().GetId())

	// 2. vote: false filter must receive ONLY non-vote txs.
	voteFalse := false
	streamNonVote, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, streamNonVote.Send(&geyserpb.SubscribeRequest{
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"nv": {Vote: &voteFalse}},
		Ping:         &geyserpb.SubscribeRequestPing{Id: 2},
	}))
	upd, err = streamNonVote.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(2), upd.GetPong().GetId())

	// 3. vote: true filter must receive ONLY vote txs.
	voteTrue := true
	streamVoteOnly, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, streamVoteOnly.Send(&geyserpb.SubscribeRequest{
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"v": {Vote: &voteTrue}},
		Ping:         &geyserpb.SubscribeRequestPing{Id: 3},
	}))
	upd, err = streamVoteOnly.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(3), upd.GetPong().GetId())

	bh := solana.Hash{0xB1}
	bid700 := feed.BankID{Slot: 700, Gen: 1}
	txNonVote := feed.TxEvent{
		Bank: bid700, Index: 0, Signature: solana.Signature{0x11}, IsVote: false,
		Tx: &solana.Transaction{
			Signatures: []solana.Signature{{0x11}},
			Message:    solana.Message{AccountKeys: []solana.PublicKey{{0x01}}},
		},
	}
	txVote := feed.TxEvent{
		Bank: bid700, Index: 1, Signature: solana.Signature{0x22}, IsVote: true,
		Tx: &solana.Transaction{
			Signatures: []solana.Signature{{0x22}},
			Message:    solana.Message{AccountKeys: []solana.PublicKey{{0x02}}},
		},
	}
	hub.PublishBank(&feed.CapturedBank{
		Bank:      bid700,
		Parent:    699,
		Blockhash: bh,
		Meta:      &feed.BlockMeta{Bank: bid700, Parent: 699, Blockhash: bh, TxCount: 2},
		Txs:       []feed.TxEvent{txNonVote, txVote},
		Union:     hub.UnionFilter(),
	})

	// Empty filter receives 2 transactions + 2 transactions_status + 1 block (containing BOTH txs).
	var gotTxSigs, gotStatusSigs []solana.Signature
	var gotBlock *geyserpb.SubscribeUpdateBlock
	for len(gotTxSigs) < 2 || len(gotStatusSigs) < 2 || gotBlock == nil {
		u, rerr := streamAll.Recv()
		require.NoError(t, rerr)
		if tx := u.GetTransaction(); tx != nil {
			gotTxSigs = append(gotTxSigs, solana.SignatureFromBytes(tx.GetTransaction().GetSignature()))
		}
		if st := u.GetTransactionStatus(); st != nil {
			gotStatusSigs = append(gotStatusSigs, solana.SignatureFromBytes(st.GetSignature()))
		}
		if blk := u.GetBlock(); blk != nil {
			gotBlock = blk
		}
	}
	require.ElementsMatch(t, []solana.Signature{txNonVote.Signature, txVote.Signature}, gotTxSigs)
	require.ElementsMatch(t, []solana.Signature{txNonVote.Signature, txVote.Signature}, gotStatusSigs)
	require.Len(t, gotBlock.GetTransactions(), 2)

	// vote: false receives ONLY non-vote.
	uNV, err := streamNonVote.Recv()
	require.NoError(t, err)
	require.Equal(t, txNonVote.Signature, solana.SignatureFromBytes(uNV.GetTransaction().GetTransaction().GetSignature()))
	require.False(t, uNV.GetTransaction().GetTransaction().GetIsVote())

	// vote: true receives ONLY vote.
	uV, err := streamVoteOnly.Recv()
	require.NoError(t, err)
	require.Equal(t, txVote.Signature, solana.SignatureFromBytes(uV.GetTransaction().GetTransaction().GetSignature()))
	require.True(t, uV.GetTransaction().GetTransaction().GetIsVote())
}

func TestMarkNotarizedByBlockhashVerifiesHashAndKeepsUnaryStreamAligned(t *testing.T) {
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)

	bv := &bankview.Publisher{}
	bv.Reset(&stubAccounts{accts: map[solana.PublicKey]*accounts.Account{}, gen: 2})
	bh100 := solana.Hash{0x10}
	bh101 := solana.Hash{0x11}
	bv.PublishProcessed(&bankview.View{Slot: 100, Blockhash: bh100, BlockHeight: 100})
	bv.MarkFinalized(100)
	bv.PublishProcessed(&bankview.View{Slot: 101, Blockhash: bh101, BlockHeight: 101})

	srv, err := NewServer(hub, bv, Config{Listen: "127.0.0.1:0", PingInterval: -1})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := geyserpb.NewGeyserClient(conn)
	confirmed := geyserpb.CommitmentLevel_CONFIRMED

	notarizedSlot := func() uint64 {
		var s uint64
		require.NoError(t, bv.Do(ctx, bankview.Notarized, 0, func(r *bankview.Read) error {
			s = r.View.Slot
			return nil
		}))
		return s
	}

	// Wrong blockhash fails closed -> bankview.Notarized stays at 100.
	require.False(t, bv.MarkNotarizedByBlockhash(101, solana.Hash{0xFF}))
	require.Equal(t, uint64(100), notarizedSlot())

	// Verified blockhash promotes bankview.Notarized (JSON-RPC confirmed) to 101,
	// while gRPC unary CONFIRMED remains aligned with Subscribe(CONFIRMED) at Finalized (100)
	// until MarkFinalized(101).
	require.True(t, bv.MarkNotarizedByBlockhash(101, bh101))
	require.Equal(t, uint64(101), notarizedSlot())

	resp, err := client.GetSlot(ctx, &geyserpb.GetSlotRequest{Commitment: &confirmed})
	require.NoError(t, err)
	require.Equal(t, uint64(100), resp.GetSlot())

	bv.MarkFinalized(101)
	resp, err = client.GetSlot(ctx, &geyserpb.GetSlotRequest{Commitment: &confirmed})
	require.NoError(t, err)
	require.Equal(t, uint64(101), resp.GetSlot())

	bhResp, err := client.GetLatestBlockhash(ctx, &geyserpb.GetLatestBlockhashRequest{Commitment: &confirmed})
	require.NoError(t, err)
	require.Equal(t, uint64(101), bhResp.GetSlot())
	require.Equal(t, bh101.String(), bhResp.GetBlockhash())
}

func TestStreamIntraSlotBlockWireCacheNotPoisonedAcrossCommitments(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	cfg.StreamIntraSlot = true
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)

	srv, err := NewServer(hub, nil, Config{Listen: "127.0.0.1:0", PingInterval: -1})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := geyserpb.NewGeyserClient(conn)

	procLevel := geyserpb.CommitmentLevel_PROCESSED
	finLevel := geyserpb.CommitmentLevel_FINALIZED
	includeTrue := true

	sProc, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, sProc.Send(&geyserpb.SubscribeRequest{
		Commitment: &procLevel,
		Blocks:     map[string]*geyserpb.SubscribeRequestFilterBlocks{"b": {IncludeTransactions: &includeTrue, IncludeAccounts: &includeTrue}},
		Ping:       &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	_, err = sProc.Recv()
	require.NoError(t, err)

	sFin, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, sFin.Send(&geyserpb.SubscribeRequest{
		Commitment: &finLevel,
		Blocks:     map[string]*geyserpb.SubscribeRequestFilterBlocks{"b": {IncludeTransactions: &includeTrue, IncludeAccounts: &includeTrue}},
		Ping:       &geyserpb.SubscribeRequestPing{Id: 2},
	}))
	_, err = sFin.Recv()
	require.NoError(t, err)

	u := hub.UnionFilter()
	bid := feed.BankID{Slot: 800, Gen: 1}
	bh := solana.Hash{0x80}
	tx1 := feed.TxEvent{
		Bank: bid, Index: 0, Signature: solana.Signature{0xA1},
		Tx: &solana.Transaction{Signatures: []solana.Signature{{0xA1}}, Message: solana.Message{AccountKeys: []solana.PublicKey{{1}}}},
	}
	tx2 := feed.TxEvent{
		Bank: bid, Index: 1, Signature: solana.Signature{0xA2},
		Tx: &solana.Transaction{Signatures: []solana.Signature{{0xA2}}, Message: solana.Message{AccountKeys: []solana.PublicKey{{2}}}},
	}

	hub.PublishStreamOpenWithUnion(bid, 799, u)
	hub.PublishStreamDelta(&feed.CapturedDelta{Bank: bid, Parent: 799, Txs: []feed.TxEvent{tx1}, Union: u})
	hub.PublishBank(&feed.CapturedBank{
		Bank:      bid,
		Parent:    799,
		Blockhash: bh,
		Meta:      &feed.BlockMeta{Bank: bid, Parent: 799, Blockhash: bh, TxCount: 2},
		Txs:       []feed.TxEvent{tx2},
		Union:     u,
	})

	uProc, err := sProc.Recv()
	require.NoError(t, err)
	require.NotNil(t, uProc.GetBlock())
	require.Len(t, uProc.GetBlock().GetTransactions(), 2)

	hub.MarkFinalized(800, solana.Hash{})
	uFin, err := sFin.Recv()
	require.NoError(t, err)
	require.NotNil(t, uFin.GetBlock())
	require.Len(t, uFin.GetBlock().GetTransactions(), 2)
}
