package grpc

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestCostUnitsField17WireEncoding(t *testing.T) {
	ev := &feed.TxEvent{
		Bank:            feed.BankID{Slot: 100, Gen: 1},
		Index:           3,
		Signature:       solana.Signature{9, 8, 7},
		Fee:             5000,
		ComputeUnits:    12345,
		CostUnits:       98765,
		HasCostUnits:    true,
		HasFullMetadata: true,
	}
	raw := encodeTxFieldWire(100, ev)
	// Walk SubscribeUpdate.transaction (4) -> SubscribeUpdateTransaction.transaction (1) -> meta (4) -> cost_units (17).
	findField := func(b []byte, wantNum protowire.Number) (protowire.Type, []byte, uint64, bool) {
		for len(b) > 0 {
			num, typ, n := protowire.ConsumeTag(b)
			require.Greater(t, n, 0)
			b = b[n:]
			switch typ {
			case protowire.BytesType:
				v, m := protowire.ConsumeBytes(b)
				require.Greater(t, m, 0)
				b = b[m:]
				if num == wantNum {
					return typ, v, 0, true
				}
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b)
				require.Greater(t, m, 0)
				b = b[m:]
				if num == wantNum {
					return typ, nil, v, true
				}
			default:
				m := protowire.ConsumeFieldValue(num, typ, b)
				require.Greater(t, m, 0)
				b = b[m:]
			}
		}
		return 0, nil, 0, false
	}
	_, txOuter, _, ok := findField(raw, 4)
	require.True(t, ok)
	_, txInfo, _, ok := findField(txOuter, 1)
	require.True(t, ok)
	_, metaBytes, _, ok := findField(txInfo, 4)
	require.True(t, ok)
	_, _, cu, ok := findField(metaBytes, 16)
	require.True(t, ok)
	require.Equal(t, uint64(12345), cu)
	_, _, costUnits, ok := findField(metaBytes, 17)
	require.True(t, ok, "field 17 (cost_units) must be present when HasCostUnits is true")
	require.Equal(t, uint64(98765), costUnits)
}

func TestVoteOnlyAllTransactionsAndBlocksOwnerMatching(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "filters.sock")
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.AllowAllAccounts = true
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{Listen: sock})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := geyserpb.NewGeyserClient(conn)

	// 1. Verify enriched GetVersion includes feed capabilities while keeping solana-core & mithril.
	verResp, err := client.GetVersion(context.Background(), &geyserpb.GetVersionRequest{})
	require.NoError(t, err)
	var verJSON map[string]any
	require.NoError(t, json.Unmarshal([]byte(verResp.Version), &verJSON))
	require.Contains(t, verJSON, "version")
	feedInfo, ok := verJSON["feed"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "true", feedInfo["allow_all_transactions"])
	require.Equal(t, "true", feedInfo["allow_all_accounts"])

	// 2. Subscribe with vote:true (no account selector) AND blocks with account_include matching an OWNER.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	voteOnly := true
	ownerKey := solana.PublicKey{0x42, 0x01}
	acctKey := solana.PublicKey{0x99, 0x02}
	incTxs := false
	incAccts := true
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{
			"votes": {Vote: &voteOnly},
		},
		Blocks: map[string]*geyserpb.SubscribeRequestFilterBlocks{
			"blk": {
				AccountInclude:      []string{ownerKey.String()},
				IncludeTransactions: &incTxs,
				IncludeAccounts:     &incAccts,
			},
		},
	}))

	require.Eventually(t, func() bool { return hub.UnionFilter() != nil }, 2*time.Second, 5*time.Millisecond)

	voteSig := solana.Signature{1}
	nonVoteSig := solana.Signature{2}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   feed.BankID{Slot: 700, Gen: 1},
		Parent: 699,
		Union:  hub.UnionFilter(),
		Meta:   &feed.BlockMeta{Bank: feed.BankID{Slot: 700, Gen: 1}, Parent: 699, TxCount: 2},
		Txs: []feed.TxEvent{
			{Bank: feed.BankID{Slot: 700, Gen: 1}, Index: 0, Signature: voteSig, IsVote: true},
			{Bank: feed.BankID{Slot: 700, Gen: 1}, Index: 1, Signature: nonVoteSig, IsVote: false},
		},
		Accounts: []feed.AccountEvent{
			{Bank: feed.BankID{Slot: 700, Gen: 1}, Pubkey: acctKey, Owner: ownerKey, Lamports: 555, WriteVersion: 1},
			{Bank: feed.BankID{Slot: 700, Gen: 1}, Pubkey: solana.PublicKey{0x77}, Owner: solana.PublicKey{0x88}, Lamports: 10, WriteVersion: 2},
		},
	})

	var gotVotes int
	var gotBlock *geyserpb.SubscribeUpdateBlock
	for gotVotes == 0 || gotBlock == nil {
		msg, err := stream.Recv()
		require.NoError(t, err)
		if tx := msg.GetTransaction(); tx != nil {
			require.True(t, tx.Transaction.IsVote, "vote:true must only deliver vote transactions")
			require.Equal(t, voteSig[:], tx.Transaction.Signature)
			gotVotes++
		}
		if blk := msg.GetBlock(); blk != nil {
			gotBlock = blk
		}
	}
	require.Equal(t, 1, gotVotes)
	require.NotNil(t, gotBlock)
	require.Len(t, gotBlock.Accounts, 1, "blocks.account_include must match account Owner as well as Pubkey")
	require.Equal(t, acctKey[:], gotBlock.Accounts[0].Pubkey)
	require.Equal(t, uint64(2), gotBlock.UpdatedAccountCount, "UpdatedAccountCount must reflect total block modified accounts")
}
