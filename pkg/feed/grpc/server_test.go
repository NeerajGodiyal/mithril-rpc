package grpc

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type stubAccounts struct {
	accts map[solana.PublicKey]*accounts.Account
	gen   uint64
}

func (s *stubAccounts) Generation() uint64 { return s.gen }
func (s *stubAccounts) LookupAt(pk [32]byte, _ uint64) (*accounts.Account, bool) {
	if a, ok := s.accts[solana.PublicKey(pk)]; ok {
		return a.Clone(), true
	}
	return nil, false
}
func (s *stubAccounts) ReadPublication() (uint64, uint64, bool) { return 1, 0, true }
func (s *stubAccounts) GetDurable(pk solana.PublicKey) (*accounts.Account, error) {
	if a, ok := s.accts[pk]; ok {
		return a.Clone(), nil
	}
	return nil, nil
}
func (s *stubAccounts) GetDurableBatch(_ context.Context, pks []solana.PublicKey, _ uint64) ([]*accounts.Account, error) {
	out := make([]*accounts.Account, len(pks))
	for i, pk := range pks {
		out[i], _ = s.GetDurable(pk)
	}
	return out, nil
}

func newTestServerEnv(t *testing.T, listen string, tokenFile string, allowAllTx bool) (*feed.Hub, *bankview.Publisher, *Server, geyserpb.GeyserClient) {
	t.Helper()
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: allowAllTx,
		ResumeSlots:          64,
		MaxSubscribers:       8,
		SubscriberQueueMB:    1,
		MaxBankCaptureMB:     16,
	})
	bv := &bankview.Publisher{}
	recentHash := solana.Hash{0xAA, 0xBB}
	recent := sealevel.SysvarRecentBlockhashes{{
		Blockhash:     recentHash,
		FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: 5000},
	}}
	st := &stubAccounts{
		gen: 2,
		accts: map[solana.PublicKey]*accounts.Account{
			sealevel.SysvarRecentBlockHashesAddr: {
				Key:      sealevel.SysvarRecentBlockHashesAddr,
				Lamports: 1,
				Data:     recent.MustMarshal(),
			},
		},
	}
	bv.Reset(st)
	v := &bankview.View{
		Slot:        100,
		ParentSlot:  99,
		BlockHeight: 500,
		Blockhash:   solana.Hash{0x11, 0x22},
		BlockID:     solana.Hash{0x33},
	}
	bv.PublishProcessed(v)
	bv.MarkFinalized(100)

	srv, err := NewServer(hub, bv, Config{
		Listen:    listen,
		TokenFile: tokenFile,
		Version:   "0.9.0-test",
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(func() {
		srv.Stop()
		hub.Close()
	})

	target := listen
	if !strings.HasPrefix(target, "unix://") && !strings.HasPrefix(target, "unix:") {
		target = srv.Addr().String()
	}
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return hub, bv, srv, geyserpb.NewGeyserClient(conn)
}

func makeSignedV0Tx(t *testing.T, altKey, writableExtra, readonlyExtra solana.PublicKey) *solana.Transaction {
	t.Helper()
	payer, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	dest := solana.PublicKey{0x55}
	tx, err := solana.NewTransaction(
		[]solana.Instruction{
			system.NewTransferInstruction(100, payer.PublicKey(), dest).Build(),
		},
		solana.Hash{0x09},
		solana.TransactionPayer(payer.PublicKey()),
		solana.TransactionAddressTables(map[solana.PublicKey]solana.PublicKeySlice{
			altKey: {writableExtra, readonlyExtra},
		}),
	)
	require.NoError(t, err)
	_, err = tx.Message.SetVersion(solana.MessageVersionV0)
	require.NoError(t, err)
	_, err = tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		if pk == payer.PublicKey() {
			return &payer
		}
		return nil
	})
	require.NoError(t, err)
	// Resolve lookups in AccountKeys as replay does before capture.
	require.NoError(t, tx.Message.ResolveLookups())
	return tx
}

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "mf-*")
	if err != nil || len(dir) > 70 {
		dir, err = os.MkdirTemp("/tmp", "mf-*")
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestUnixSocketPermissionsAndFailClosedAuth(t *testing.T) {
	dir := filepath.Join(shortSocketDir(t), "sub")
	sockPath := filepath.Join(dir, "feed.sock")
	listen := "unix://" + sockPath

	_, _, _, client := newTestServerEnv(t, listen, "", false)

	dirInfo, err := os.Stat(dir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

	sockInfo, err := os.Lstat(sockPath)
	require.NoError(t, err)
	assert.NotZero(t, sockInfo.Mode()&os.ModeSocket)
	assert.Equal(t, os.FileMode(0o600), sockInfo.Mode().Perm())

	pong, err := client.Ping(context.Background(), &geyserpb.PingRequest{Count: 7})
	require.NoError(t, err)
	assert.Equal(t, int32(7), pong.Count)

	// Non-loopback TCP MUST fail closed without token_file.
	hub := feed.NewHub(feed.Config{})
	defer hub.Close()
	_, err = NewServer(hub, nil, Config{Listen: "0.0.0.0:0"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires feed.token_file")

	// World-readable token_file MUST fail closed.
	tokDir := t.TempDir()
	badTok := filepath.Join(tokDir, "tok-bad")
	require.NoError(t, os.WriteFile(badTok, []byte("secret-token\n"), 0o644))
	_, err = NewServer(hub, nil, Config{Listen: "0.0.0.0:0", TokenFile: badTok})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too permissive")

	// Strict 0600 token_file enforces x-token even on loopback when configured.
	goodTok := filepath.Join(tokDir, "tok-good")
	require.NoError(t, os.WriteFile(goodTok, []byte("super-secret-xyz\n"), 0o600))
	_, _, _, authedClient := newTestServerEnv(t, "127.0.0.1:0", goodTok, false)

	_, err = authedClient.Ping(context.Background(), &geyserpb.PingRequest{Count: 1})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	badCtx := metadata.AppendToOutgoingContext(context.Background(), "x-token", "wrong-token")
	_, err = authedClient.Ping(badCtx, &geyserpb.PingRequest{Count: 1})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	okCtx := metadata.AppendToOutgoingContext(context.Background(), "x-token", "super-secret-xyz")
	pong, err = authedClient.Ping(okCtx, &geyserpb.PingRequest{Count: 42})
	require.NoError(t, err)
	assert.Equal(t, int32(42), pong.Count)
}

func TestUnaryRPCs(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "u.sock")
	_, _, _, client := newTestServerEnv(t, sock, "", false)
	ctx := context.Background()

	slotResp, err := client.GetSlot(ctx, &geyserpb.GetSlotRequest{})
	require.NoError(t, err)
	assert.Equal(t, uint64(100), slotResp.Slot)

	conf := geyserpb.CommitmentLevel_CONFIRMED
	confSlot, err := client.GetSlot(ctx, &geyserpb.GetSlotRequest{Commitment: &conf})
	require.NoError(t, err)
	assert.Equal(t, uint64(100), confSlot.Slot)

	bhResp, err := client.GetBlockHeight(ctx, &geyserpb.GetBlockHeightRequest{})
	require.NoError(t, err)
	assert.Equal(t, uint64(500), bhResp.BlockHeight)

	lbhResp, err := client.GetLatestBlockhash(ctx, &geyserpb.GetLatestBlockhashRequest{})
	require.NoError(t, err)
	assert.Equal(t, uint64(100), lbhResp.Slot)
	assert.Equal(t, solana.Hash{0x11, 0x22}.String(), lbhResp.Blockhash)
	assert.Equal(t, uint64(500+maxProcessingAge), lbhResp.LastValidBlockHeight)

	// Check current hash + SysvarRecentBlockhashes entry + absent hash.
	validCur, err := client.IsBlockhashValid(ctx, &geyserpb.IsBlockhashValidRequest{
		Blockhash: solana.Hash{0x11, 0x22}.String(),
	})
	require.NoError(t, err)
	assert.True(t, validCur.Valid)

	validRecent, err := client.IsBlockhashValid(ctx, &geyserpb.IsBlockhashValidRequest{
		Blockhash: solana.Hash{0xAA, 0xBB}.String(),
	})
	require.NoError(t, err)
	assert.True(t, validRecent.Valid)

	validMissing, err := client.IsBlockhashValid(ctx, &geyserpb.IsBlockhashValidRequest{
		Blockhash: solana.Hash{0xEE}.String(),
	})
	require.NoError(t, err)
	assert.False(t, validMissing.Valid)

	verResp, err := client.GetVersion(ctx, &geyserpb.GetVersionRequest{})
	require.NoError(t, err)
	var parsedVer map[string]map[string]string
	require.NoError(t, json.Unmarshal([]byte(verResp.Version), &parsedVer))
	assert.Equal(t, "0.9.0-test", parsedVer["version"]["mithril"])
}

func TestStreamSubscriptionEndToEndCompressionDynamicFiltersAndErrors(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "s.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", true)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	acctA := solana.PublicKey{0x10}
	ownerA := solana.PublicKey{0x20}
	altKey := solana.PublicKey{0x30}
	altW := solana.PublicKey{0x31}
	altR := solana.PublicKey{0x32}
	tx := makeSignedV0Tx(t, altKey, altW, altR)

	// Use zstd compression AND CloseSend after initial SubscribeRequest.
	stream, err := client.Subscribe(ctx, grpc.UseCompressor(ZstdName))
	require.NoError(t, err)

	req := &geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"my_accts": {
				Owner: []string{ownerA.String()},
				Filters: []*geyserpb.SubscribeRequestFilterAccountsFilter{
					{
						Filter: &geyserpb.SubscribeRequestFilterAccountsFilter_Memcmp{
							Memcmp: &geyserpb.SubscribeRequestFilterAccountsFilterMemcmp{
								Offset: 1,
								Data:   &geyserpb.SubscribeRequestFilterAccountsFilterMemcmp_Bytes{Bytes: []byte{0xBB, 0xCC}},
							},
						},
					},
				},
			},
		},
		AccountsDataSlice: []*geyserpb.SubscribeRequestAccountsDataSlice{
			{Offset: 1, Length: 2},
		},
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{
			"my_txs": {AccountInclude: []string{altW.String()}},
		},
		TransactionsStatus: map[string]*geyserpb.SubscribeRequestFilterTransactions{
			"my_status": {AccountInclude: []string{altW.String()}},
		},
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{
			"my_meta": {},
		},
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"my_slots": {},
		},
	}
	require.NoError(t, stream.Send(req))
	// Ping keepalive MUST NOT clear active filters; test interactive ping too, then CloseSend.
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Ping: &geyserpb.SubscribeRequestPing{Id: 99},
	}))

	pongUpd, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, pongUpd.GetPong())
	assert.Equal(t, int32(99), pongUpd.GetPong().Id)

	// Half-close client send stream: server must keep streaming updates.
	require.NoError(t, stream.CloseSend())

	// Also open a second healthy gzip subscriber sharing encode-once inner protos.
	stream2, err := client.Subscribe(ctx, grpc.UseCompressor(GzipName))
	require.NoError(t, err)
	conf := geyserpb.CommitmentLevel_CONFIRMED
	require.NoError(t, stream2.Send(&geyserpb.SubscribeRequest{
		Commitment: &conf,
		Slots:      map[string]*geyserpb.SubscribeRequestFilterSlots{"conf_slots": {}},
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{"conf_meta": {}},
		Ping:       &geyserpb.SubscribeRequestPing{Id: 102},
	}))
	pong2, err := stream2.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(102), pong2.GetPong().Id)

	// Wait briefly for union filter to propagate before publishing bank.
	require.Eventually(t, func() bool {
		return hub.UnionFilter() != nil && hub.UnionFilter().HasBlockMetaInterest()
	}, 2*time.Second, 5*time.Millisecond)

	errBytes := []byte{0x08, 0, 0, 0, 0x01} // TransactionError::InstructionError
	bankID := feed.BankID{Slot: 101, Gen: 1}
	hub.PublishBank(&feed.CapturedBank{
		Bank:       bankID,
		Parent:     100,
		BlockID:    solana.Hash{0x44},
		HasBlockID: true,
		Union:      hub.UnionFilter(),
		Meta: &feed.BlockMeta{
			Bank:      bankID,
			Parent:    100,
			Blockhash: solana.Hash{0x44},
			TxCount:   1,
		},
		Txs: []feed.TxEvent{
			{
				Bank:         bankID,
				Index:        0,
				Signature:    tx.Signatures[0],
				Tx:           tx,
				Loaded:       feed.LoadedAddresses{Writable: []solana.PublicKey{altW}, Readonly: []solana.PublicKey{altR}},
				Err:          errBytes,
				Fee:          5_000,
				ComputeUnits: 420,
				PreBalances:  []uint64{10_000, 1_000},
				PostBalances: []uint64{5_000, 1_000},
			},
		},
		Accounts: []feed.AccountEvent{
			{
				Bank:         bankID,
				Pubkey:       acctA,
				Lamports:     1234,
				Owner:        ownerA,
				Data:         []byte{0xAA, 0xBB, 0xCC, 0xDD},
				WriteVersion: 11,
				TxIndex:      0,
				Signature:    tx.Signatures[0],
			},
			{
				Bank:         bankID,
				Pubkey:       solana.PublicKey{0x99},
				Lamports:     10,
				Owner:        ownerA,
				Data:         []byte{0x00, 0x00, 0x00, 0x00}, // fails memcmp
				WriteVersion: 12,
				TxIndex:      -1,
			},
		},
	})

	// Subscriber 1 (Processed) receives account (sliced [1:3]), tx (static keys only!), tx_status, block_meta, slot_completed -> slot_processed.
	var gotAcct, gotTx, gotTxStatus, gotMeta, gotCompleted, gotSlot bool
	for i := 0; i < 6; i++ {
		upd, rerr := stream.Recv()
		require.NoError(t, rerr)
		switch u := upd.UpdateOneof.(type) {
		case *geyserpb.SubscribeUpdate_Account:
			gotAcct = true
			assert.Equal(t, []string{"my_accts"}, upd.Filters)
			assert.Equal(t, []byte{0xBB, 0xCC}, u.Account.Account.Data)
			assert.Equal(t, uint64(11), u.Account.Account.WriteVersion)
		case *geyserpb.SubscribeUpdate_Transaction:
			gotTx = true
			assert.Equal(t, []string{"my_txs"}, upd.Filters)
			ti := u.Transaction.Transaction
			assert.Equal(t, errBytes, ti.Meta.Err.Err)
			assert.True(t, ti.Transaction.Message.Versioned)
			// Resolved ALT keys must NOT be duplicated in static Message.AccountKeys.
			assert.Len(t, ti.Transaction.Message.AccountKeys, 3)
			assert.Equal(t, [][]byte{altW[:]}, ti.Meta.LoadedWritableAddresses)
			assert.Equal(t, [][]byte{altR[:]}, ti.Meta.LoadedReadonlyAddresses)
		case *geyserpb.SubscribeUpdate_TransactionStatus:
			gotTxStatus = true
			assert.Equal(t, []string{"my_status"}, upd.Filters)
			assert.Equal(t, errBytes, u.TransactionStatus.Err.Err)
		case *geyserpb.SubscribeUpdate_BlockMeta:
			gotMeta = true
			assert.Equal(t, []string{"my_meta"}, upd.Filters)
			assert.Equal(t, uint64(101), u.BlockMeta.Slot)
		case *geyserpb.SubscribeUpdate_Slot:
			assert.Equal(t, []string{"my_slots"}, upd.Filters)
			if u.Slot.Status == geyserpb.SlotStatus_SLOT_COMPLETED {
				assert.False(t, gotSlot, "SLOT_COMPLETED must precede SLOT_PROCESSED")
				gotCompleted = true
			} else {
				assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, u.Slot.Status)
				gotSlot = true
			}
		}
	}
	assert.True(t, gotAcct && gotTx && gotTxStatus && gotMeta && gotCompleted && gotSlot)

	// MarkNotarized does NOT trigger CONFIRMED subscriber (Alpenglow CONFIRMED maps to Finalized).
	hub.MarkNotarized(101, solana.Hash{0x44})
	notifProcessedSlot, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CONFIRMED, notifProcessedSlot.GetSlot().Status)

	// Finalize -> CONFIRMED subscriber (stream2) receives initial BlockMeta + SLOT_FINALIZED.
	hub.MarkFinalized(101, solana.Hash{0x44})
	upd2a, err := stream2.Recv()
	require.NoError(t, err)
	upd2b, err := stream2.Recv()
	require.NoError(t, err)
	assert.NotNil(t, upd2a.GetBlockMeta())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_FINALIZED, upd2b.GetSlot().Status)
}

func TestRequestValidationRejectionsAndOutOfRange(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "r.sock")
	_, _, _, client := newTestServerEnv(t, sock, "", false)
	ctx := context.Background()

	// blocks with empty account_include rejected with InvalidArgument when AllowAllTransactions=false
	st, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Blocks: map[string]*geyserpb.SubscribeRequestFilterBlocks{"b": {}},
	}))
	_, err = st.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// all-accounts rejected with InvalidArgument when AllowAllAccounts=false
	st, err = client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"all": {}},
	}))
	_, err = st.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// accounts_data_slice uint64 overflow -> InvalidArgument
	st, err = client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		AccountsDataSlice: []*geyserpb.SubscribeRequestAccountsDataSlice{
			{Offset: ^uint64(0) - 5, Length: 10},
		},
	}))
	_, err = st.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// Unknown protobuf field (e.g. field 12 block_footer or nested unknown) -> Unimplemented
	rawBase, err := proto.Marshal(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
	})
	require.NoError(t, err)
	rawWithUnknown := protowire.AppendTag(rawBase, 12, protowire.BytesType)
	rawWithUnknown = protowire.AppendBytes(rawWithUnknown, []byte{0x08, 0x01})
	var unknownReq geyserpb.SubscribeRequest
	require.NoError(t, proto.Unmarshal(rawWithUnknown, &unknownReq))
	parsed, perr := parseSubscribeRequest(&unknownReq)
	require.Nil(t, parsed)
	assert.Equal(t, codes.Unimplemented, status.Code(perr))

	// Also verify unknown wire bytes sent over gRPC connection directly via proto ForceCodec.
	conn, err := grpc.NewClient(sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawBytesCodec{})),
	)
	require.NoError(t, err)
	defer conn.Close()
	rawStream, err := conn.NewStream(ctx, &geyserpb.Geyser_ServiceDesc.Streams[0], "/geyser.Geyser/Subscribe")
	require.NoError(t, err)
	require.NoError(t, rawStream.SendMsg(rawWithUnknown))
	var dummy []byte
	err = rawStream.RecvMsg(&dummy)
	assert.Equal(t, codes.Unimplemented, status.Code(err))

	// Dynamic filter update works and ping keepalive preserves it.
	ctxDyn, cancelDyn := context.WithTimeout(ctx, 5*time.Second)
	stDyn, err := client.Subscribe(ctxDyn)
	require.NoError(t, err)
	require.NoError(t, stDyn.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s1": {}},
	}))
	require.NoError(t, stDyn.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s2": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 11},
	}))
	upd, err := stDyn.Recv()
	require.NoError(t, err)
	assert.Equal(t, int32(11), upd.GetPong().Id)
	cancelDyn()

	// from_slot beyond retained window -> OutOfRange.
	from0 := uint64(0)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	stOOR, err := client.Subscribe(ctx2)
	require.NoError(t, err)
	require.NoError(t, stOOR.Send(&geyserpb.SubscribeRequest{
		FromSlot: &from0,
		Slots:    map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
	}))
	_, err = stOOR.Recv()
	assert.Equal(t, codes.OutOfRange, status.Code(err))
}

func TestSlowReaderIsolationReturnsResourceExhausted(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "slow.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", false)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	owner := solana.PublicKey{0xAA}
	req := &geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"heavy": {Owner: []string{owner.String()}},
		},
	}

	fastStream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	reqFast := proto.Clone(req).(*geyserpb.SubscribeRequest)
	reqFast.Ping = &geyserpb.SubscribeRequestPing{Id: 1}
	require.NoError(t, fastStream.Send(reqFast))
	pongF, err := fastStream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(1), pongF.GetPong().Id)

	slowStream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	reqSlow := proto.Clone(req).(*geyserpb.SubscribeRequest)
	reqSlow.Ping = &geyserpb.SubscribeRequestPing{Id: 2}
	require.NoError(t, slowStream.Send(reqSlow))
	pongS, err := slowStream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(2), pongS.GetPong().Id)

	// Drain fastStream in background while never reading slowStream.
	var fastCount atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			_, rerr := fastStream.Recv()
			if rerr != nil {
				return
			}
			fastCount.Add(1)
		}
	}()

	payload := make([]byte, 256*1024)
	_, _ = rand.Read(payload)
	const burstBanks = 16
	for slot := uint64(200); slot < 200+burstBanks; slot++ {
		bankID := feed.BankID{Slot: slot, Gen: slot}
		hub.PublishBank(&feed.CapturedBank{
			Bank:   bankID,
			Parent: slot - 1,
			Union:  hub.UnionFilter(),
			Accounts: []feed.AccountEvent{
				{
					Bank:         bankID,
					Pubkey:       solana.PublicKey{byte(slot)},
					Owner:        owner,
					Lamports:     1000,
					Data:         payload,
					WriteVersion: slot,
					TxIndex:      0,
				},
			},
		})
		// Yield briefly so the healthy subscriber's HTTP/2 reader drains every
		// bank without overflowing its 1 MiB queue under -race, while slowStream
		// never reads and backs up.
		time.Sleep(15 * time.Millisecond)
	}

	// Now drain any already-buffered frames from slowStream until it hits ResourceExhausted.
	var slowErr error
	for i := 0; i < burstBanks+4; i++ {
		_, rerr := slowStream.Recv()
		if rerr != nil {
			slowErr = rerr
			break
		}
	}
	require.Equal(t, codes.ResourceExhausted, status.Code(slowErr))

	// Publish one more bank and verify fastStream still receives cleanly.
	bankID := feed.BankID{Slot: 300, Gen: 300}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   bankID,
		Parent: 299,
		Union:  hub.UnionFilter(),
		Accounts: []feed.AccountEvent{
			{
				Bank:         bankID,
				Pubkey:       solana.PublicKey{0xFE},
				Owner:        owner,
				Lamports:     999,
				Data:         []byte{1, 2, 3},
				WriteVersion: 300,
				TxIndex:      0,
			},
		},
	})
	require.Eventually(t, func() bool {
		return fastCount.Load() >= burstBanks+1
	}, 5*time.Second, 10*time.Millisecond, "healthy reader must receive all banks")
	cancel()
	wg.Wait()
	assert.GreaterOrEqual(t, fastCount.Load(), int64(burstBanks+1), "healthy reader must not lose batches when slow reader is evicted")
}

type rawBytesCodec struct{}

func (rawBytesCodec) Name() string { return "proto" }
func (rawBytesCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("expected []byte")
	}
	return b, nil
}
func (rawBytesCodec) Unmarshal(data []byte, v any) error {
	p, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("expected *[]byte")
	}
	*p = append([]byte(nil), data...)
	return nil
}

func TestFeedGrpcFullMetadataEncoding(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		FullTxMetadata:       true,
		ResumeSlots:          16,
		MaxSubscribers:       4,
		SubscriberQueueMB:    16,
	})
	defer hub.Close()
	bv := &bankview.Publisher{}
	srv, err := NewServer(hub, bv, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	srv.Start()
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := geyserpb.NewGeyserClient(conn)

	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"t": {}},
		Ping:         &geyserpb.SubscribeRequestPing{Id: 11},
	}))
	pong, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(11), pong.GetPong().Id)

	require.Eventually(t, func() bool {
		return hub.UnionFilter() != nil && hub.UnionFilter().HasTxInterest()
	}, 2*time.Second, 5*time.Millisecond)

	mint := solana.MustPublicKeyFromBase58("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
	owner := solana.MustPublicKeyFromBase58("11111111111111111111111111111111")
	retProg := solana.MustPublicKeyFromBase58("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")
	tx := &solana.Transaction{
		Signatures: []solana.Signature{{0x41}},
		Message: solana.Message{
			AccountKeys: []solana.PublicKey{owner, mint, retProg},
		},
	}
	bankID := feed.BankID{Slot: 700, Gen: 1}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   bankID,
		Parent: 699,
		Union:  hub.UnionFilter(),
		Txs: []feed.TxEvent{
			{
				Bank:            bankID,
				Index:           0,
				Signature:       tx.Signatures[0],
				Tx:              tx,
				Fee:             5000,
				ComputeUnits:    21000,
				PreBalances:     []uint64{10000, 0, 1},
				PostBalances:    []uint64{5000, 0, 1},
				HasFullMetadata: true,
				LogMessages:     []string{"Program Tokenkeg invoke [1]", "Program log: ok"},
				InnerInstructions: []feed.InnerInstructionGroup{
					{
						Index: 0,
						Instructions: []feed.InnerInstruction{
							{ProgramIDIndex: 2, Accounts: []uint8{0, 1}, Data: []byte{9, 8}, StackHeight: 2},
						},
					},
				},
				PreTokenBalances: []feed.TokenBalance{
					{AccountIndex: 1, Mint: mint, Owner: owner, ProgramID: retProg, Amount: 1_500_000, Decimals: 6},
				},
				PostTokenBalances: []feed.TokenBalance{
					{AccountIndex: 1, Mint: mint, Owner: owner, ProgramID: retProg, Amount: 123, Decimals: 6},
				},
				ReturnData: &feed.ReturnData{ProgramID: retProg, Data: []byte{0xDE, 0xAD}},
			},
		},
	})

	upd, err := stream.Recv()
	require.NoError(t, err)
	ti := upd.GetTransaction().GetTransaction()
	require.NotNil(t, ti)
	meta := ti.GetMeta()
	require.NotNil(t, meta)
	assert.False(t, meta.LogMessagesNone)
	assert.Equal(t, []string{"Program Tokenkeg invoke [1]", "Program log: ok"}, meta.LogMessages)
	assert.False(t, meta.InnerInstructionsNone)
	require.Len(t, meta.InnerInstructions, 1)
	assert.Equal(t, uint32(2), meta.InnerInstructions[0].Instructions[0].GetStackHeight())
	require.Len(t, meta.PreTokenBalances, 1)
	assert.Equal(t, "1500000", meta.PreTokenBalances[0].UiTokenAmount.Amount)
	assert.Equal(t, "1.5", meta.PreTokenBalances[0].UiTokenAmount.UiAmountString)
	assert.Equal(t, "0.000123", meta.PostTokenBalances[0].UiTokenAmount.UiAmountString)
	assert.False(t, meta.ReturnDataNone)
	require.NotNil(t, meta.ReturnData)
	assert.Equal(t, []byte{0xDE, 0xAD}, meta.ReturnData.Data)
}

func TestFeedGrpcStreamingIntraSlotAndAbandon(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		StreamIntraSlot:      true,
		ResumeSlots:          16,
		MaxSubscribers:       4,
		SubscriberQueueMB:    16,
	})
	defer hub.Close()
	bv := &bankview.Publisher{}
	srv, err := NewServer(hub, bv, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	srv.Start()
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := geyserpb.NewGeyserClient(conn)

	pk := solana.MustPublicKeyFromBase58("SysvarC1ock11111111111111111111111111111111")
	owner := solana.MustPublicKeyFromBase58("Sysvar1111111111111111111111111111111111111")

	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{pk.String()}}},
		Slots:    map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		Ping:     &geyserpb.SubscribeRequestPing{Id: 21},
	}))
	pong, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(21), pong.GetPong().Id)
	require.Eventually(t, func() bool {
		return hub.UnionFilter() != nil && hub.UnionFilter().HasAccountInterest()
	}, 2*time.Second, 5*time.Millisecond)

	// Stream open + delta BEFORE seal.
	bank1 := feed.BankID{Slot: 801, Gen: 1}
	hub.PublishStreamOpen(bank1, 800)
	uOpen, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, geyserpb.SlotStatus_SLOT_CREATED_BANK, uOpen.GetSlot().GetStatus())

	hub.PublishStreamDelta(&feed.CapturedDelta{
		Bank:   bank1,
		Parent: 800,
		Accounts: []feed.AccountEvent{
			{Bank: bank1, Pubkey: pk, Owner: owner, Lamports: 500, Data: []byte{1, 2}, WriteVersion: 1, TxIndex: 0},
		},
		Union: hub.UnionFilter(),
	})
	uAcct, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, uAcct.GetAccount())
	assert.Equal(t, uint64(500), uAcct.GetAccount().Account.Lamports)

	// Seal delivers SLOT_COMPLETED then SLOT_PROCESSED (no duplicate account!) when tail is empty.
	hub.PublishBank(&feed.CapturedBank{
		Bank:       bank1,
		Parent:     800,
		BlockID:    solana.Hash{0x81},
		HasBlockID: true,
		Union:      hub.UnionFilter(),
	})
	uCompleted, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, uCompleted.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_COMPLETED, uCompleted.GetSlot().GetStatus())
	uSealed, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, uSealed.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, uSealed.GetSlot().GetStatus())

	// Second streaming bank gets discarded -> SLOT_DEAD delivered promptly.
	bank2 := feed.BankID{Slot: 802, Gen: 2}
	hub.PublishStreamOpen(bank2, 801)
	uOpen2, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CREATED_BANK, uOpen2.GetSlot().GetStatus())
	hub.AbandonBank(bank2, "streaming discard: timeout")
	uDead, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, uDead.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_DEAD, uDead.GetSlot().GetStatus())
	assert.Contains(t, uDead.GetSlot().GetDeadError(), "timeout")
}

type testGrpcHistoryProvider struct {
	first uint64
	last  uint64
	banks map[uint64]*feed.CapturedBank
}

func (p *testGrpcHistoryProvider) Range(context.Context) (uint64, uint64, bool, error) {
	return p.first, p.last, p.last >= p.first && len(p.banks) > 0, nil
}

func (p *testGrpcHistoryProvider) Slots(_ context.Context, from, to uint64) ([]uint64, error) {
	var out []uint64
	for s := from; s <= to; s++ {
		if _, ok := p.banks[s]; ok {
			out = append(out, s)
		}
	}
	return out, nil
}

func (p *testGrpcHistoryProvider) ReplayBank(_ context.Context, slot uint64, filter *feed.UnionFilter, _ bool) (*feed.CapturedBank, error) {
	cb := *p.banks[slot]
	cb.Union = filter
	return &cb, nil
}

func TestFeedGrpcHistoryResume(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		HistoryResume:        true,
		ResumeSlots:          8,
		MaxSubscribers:       4,
		SubscriberQueueMB:    16,
	})
	defer hub.Close()

	pk := solana.MustPublicKeyFromBase58("SysvarC1ock11111111111111111111111111111111")
	owner := solana.MustPublicKeyFromBase58("Sysvar1111111111111111111111111111111111111")
	hp := &testGrpcHistoryProvider{
		first: 50,
		last:  52,
		banks: make(map[uint64]*feed.CapturedBank),
	}
	for s := uint64(50); s <= 52; s++ {
		hp.banks[s] = &feed.CapturedBank{
			Bank:       feed.BankID{Slot: s, Gen: s},
			Parent:     s - 1,
			BlockID:    solana.Hash{byte(s)},
			HasBlockID: true,
			Accounts: []feed.AccountEvent{
				{Bank: feed.BankID{Slot: s, Gen: s}, Pubkey: pk, Owner: owner, Lamports: 1000 + s, Data: []byte{byte(s)}, WriteVersion: s, TxIndex: -1},
			},
		}
	}
	hub.SetHistoryProvider(hp)

	bv := &bankview.Publisher{}
	srv, err := NewServer(hub, bv, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	srv.Start()
	defer srv.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := geyserpb.NewGeyserClient(conn)

	// Below firstHist -> OutOfRange naming slot 50.
	badFrom := uint64(49)
	badStream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, badStream.Send(&geyserpb.SubscribeRequest{
		FromSlot: &badFrom,
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{pk.String()}}},
	}))
	_, err = badStream.Recv()
	require.Equal(t, codes.OutOfRange, status.Code(err))
	require.Contains(t, err.Error(), "50")

	// FromSlot=51 across empty ring -> receives 51, 52 from history + 53 live.
	goodFrom := uint64(51)
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		FromSlot: &goodFrom,
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{pk.String()}}},
		Slots:    map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
	}))

	// Publish live slot 53 after subscription starts.
	require.Eventually(t, func() bool { return hub.UnionFilter() != nil }, 2*time.Second, 5*time.Millisecond)
	hub.PublishBank(&feed.CapturedBank{
		Bank:       feed.BankID{Slot: 53, Gen: 53},
		Parent:     52,
		BlockID:    solana.Hash{53},
		HasBlockID: true,
		Union:      hub.UnionFilter(),
		Accounts: []feed.AccountEvent{
			{Bank: feed.BankID{Slot: 53, Gen: 53}, Pubkey: pk, Owner: owner, Lamports: 1053, Data: []byte{53}, WriteVersion: 53, TxIndex: -1},
		},
	})

	var seenSlots []uint64
	for len(seenSlots) < 3 {
		u, rerr := stream.Recv()
		require.NoError(t, rerr)
		if acct := u.GetAccount(); acct != nil {
			seenSlots = append(seenSlots, acct.Slot)
		}
	}
	assert.Equal(t, []uint64{51, 52, 53}, seenSlots)
}

func TestMultiTokenFileRotationAuth(t *testing.T) {
	tokDir := t.TempDir()
	tokPath := filepath.Join(tokDir, "tokens")
	require.NoError(t, os.WriteFile(tokPath, []byte("\n  token-primary  \n\ntoken-secondary\n"), 0o600))

	_, _, _, client := newTestServerEnv(t, "127.0.0.1:0", tokPath, false)
	ctx := context.Background()

	// Both primary and secondary tokens work for unary & streaming calls.
	for i, tok := range []string{"token-primary", "token-secondary"} {
		authCtx := metadata.AppendToOutgoingContext(ctx, "x-token", tok)
		pong, err := client.Ping(authCtx, &geyserpb.PingRequest{Count: int32(10 + i)})
		require.NoError(t, err)
		assert.Equal(t, int32(10+i), pong.Count)

		st, err := client.Subscribe(authCtx)
		require.NoError(t, err)
		require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
			Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
			Ping:  &geyserpb.SubscribeRequestPing{Id: int32(20 + i)},
		}))
		u, err := st.Recv()
		require.NoError(t, err)
		assert.Equal(t, int32(20+i), u.GetPong().Id)
	}

	// Unknown token fails Unauthenticated on both unary and stream.
	badCtx := metadata.AppendToOutgoingContext(ctx, "x-token", "token-revoked")
	_, err := client.Ping(badCtx, &geyserpb.PingRequest{Count: 1})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	badStream, err := client.Subscribe(badCtx)
	if err == nil {
		_ = badStream.Send(&geyserpb.SubscribeRequest{Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}}})
		_, err = badStream.Recv()
	}
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSlotDurableSuppressedAndFilterByCommitmentSlotOrdering(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "dur.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", false)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fbcTrue := true
	processed := geyserpb.CommitmentLevel_PROCESSED
	stProcessedFBC, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stProcessedFBC.Send(&geyserpb.SubscribeRequest{
		Commitment: &processed,
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"p_only": {FilterByCommitment: &fbcTrue},
		},
		Ping: &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	uPing, err := stProcessedFBC.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(1), uPing.GetPong().Id)

	stAll, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stAll.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"all": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 2},
	}))
	uPing2, err := stAll.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(2), uPing2.GetPong().Id)

	require.Eventually(t, func() bool { return hub.UnionFilter() != nil }, time.Second, 5*time.Millisecond)

	hub.PublishBank(&feed.CapturedBank{
		Bank:       feed.BankID{Slot: 300, Gen: 1},
		Parent:     299,
		BlockID:    solana.Hash{0x30},
		HasBlockID: true,
		Union:      hub.UnionFilter(),
	})

	// FilterByCommitment=true at PROCESSED receives ONLY SLOT_PROCESSED (no SLOT_COMPLETED).
	uP, err := stProcessedFBC.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, uP.GetSlot().Status)

	// Unfiltered slot subscription receives SLOT_COMPLETED then SLOT_PROCESSED.
	u1, err := stAll.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_COMPLETED, u1.GetSlot().Status)
	u2, err := stAll.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, u2.GetSlot().Status)

	// Finalize -> MarkDurable: SLOT_CONFIRMED (implied) then SLOT_FINALIZED once, SlotDurable suppressed completely.
	hub.MarkFinalized(300, solana.Hash{0x30})
	hub.MarkDurable(300)

	uConf, err := stAll.Recv()
	require.NoError(t, err)
	require.NotNil(t, uConf.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CONFIRMED, uConf.GetSlot().Status)
	u3, err := stAll.Recv()
	require.NoError(t, err)
	require.NotNil(t, u3.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_FINALIZED, u3.GetSlot().Status)
	require.NoError(t, stAll.Send(&geyserpb.SubscribeRequest{Ping: &geyserpb.SubscribeRequestPing{Id: 99}}))
	u4, err := stAll.Recv()
	require.NoError(t, err)
	require.NotNil(t, u4.GetPong(), "SlotDurable must not emit a duplicate SLOT_FINALIZED before pong")
	assert.Equal(t, int32(99), u4.GetPong().Id)
}

func TestErrGapReturnsResourceExhaustedWithLastSlot(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "gap.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", false)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 3},
	}))
	_, err = st.Recv()
	require.NoError(t, err)
	require.Eventually(t, func() bool { return hub.UnionFilter() != nil }, time.Second, 5*time.Millisecond)

	hub.PublishBank(&feed.CapturedBank{Bank: feed.BankID{Slot: 400, Gen: 1}, Parent: 399, BlockID: solana.Hash{4}, Union: hub.UnionFilter()})
	uC, err := st.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_COMPLETED, uC.GetSlot().Status)
	uP, err := st.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, uP.GetSlot().Status)

	// Signal capture/queue gap -> stream must end with RESOURCE_EXHAUSTED naming slot=400.
	hub.PublishBank(&feed.CapturedBank{
		Bank:             feed.BankID{Slot: 401, Gen: 2},
		Incomplete:       true,
		IncompleteReason: "capture budget exceeded",
	})
	_, err = st.Recv()
	require.Error(t, err)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.Contains(t, err.Error(), "400")
}

func TestDynamicUpdateFiltersPreservesQueuedBatchLabels(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "dyn.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", false)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Slots:      map[string]*geyserpb.SubscribeRequestFilterSlots{"old_slot": {}},
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{"old_meta": {}},
		Ping:       &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	_, err = st.Recv()
	require.NoError(t, err)
	require.Eventually(t, func() bool { return hub.UnionFilter() != nil && hub.UnionFilter().HasBlockMetaInterest() }, time.Second, 5*time.Millisecond)

	// Publish bank 500 under old filters, wait briefly for hub dispatch into sub queue,
	// then immediately rotate filters to new_slot/new_meta before reading bank 500.
	hub.PublishBank(&feed.CapturedBank{
		Bank:       feed.BankID{Slot: 500, Gen: 1},
		Parent:     499,
		BlockID:    solana.Hash{5},
		HasBlockID: true,
		Meta:       &feed.BlockMeta{Bank: feed.BankID{Slot: 500, Gen: 1}, Parent: 499, Blockhash: solana.Hash{5}},
		Union:      hub.UnionFilter(),
	})
	time.Sleep(20 * time.Millisecond)

	require.NoError(t, st.Send(&geyserpb.SubscribeRequest{
		Slots:      map[string]*geyserpb.SubscribeRequestFilterSlots{"new_slot": {}},
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{"new_meta": {}},
		Ping:       &geyserpb.SubscribeRequestPing{Id: 2},
	}))

	// Drain until pong(2) so UpdateFilters is active, then publish bank 501.
	var meta500Filters, slot500Filters []string
	for {
		u, rerr := st.Recv()
		require.NoError(t, rerr)
		if p := u.GetPong(); p != nil && p.Id == 2 {
			break
		}
		if bm := u.GetBlockMeta(); bm != nil && bm.Slot == 500 {
			meta500Filters = u.Filters
		}
		if sl := u.GetSlot(); sl != nil && sl.Slot == 500 {
			slot500Filters = u.Filters
		}
	}
	assert.Equal(t, []string{"old_meta"}, meta500Filters)
	assert.Equal(t, []string{"old_slot"}, slot500Filters)

	hub.PublishBank(&feed.CapturedBank{
		Bank:       feed.BankID{Slot: 501, Gen: 2},
		Parent:     500,
		BlockID:    solana.Hash{6},
		HasBlockID: true,
		Meta:       &feed.BlockMeta{Bank: feed.BankID{Slot: 501, Gen: 2}, Parent: 500, Blockhash: solana.Hash{6}},
		Union:      hub.UnionFilter(),
	})
	uMeta501, err := st.Recv()
	require.NoError(t, err)
	require.NotNil(t, uMeta501.GetBlockMeta())
	assert.Equal(t, uint64(501), uMeta501.GetBlockMeta().Slot)
	assert.Equal(t, []string{"new_meta"}, uMeta501.Filters)
}

func TestZstdBoundedDecoderAndSpeedFastestRoundtrip(t *testing.T) {
	c := &zstdCompressor{}
	payload := []byte(strings.Repeat("mithril-yellowstone-geyser-zstd-fast-payload-", 256))
	var buf strings.Builder
	w, err := c.Compress(&buf)
	require.NoError(t, err)
	n, err := w.Write(payload)
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	require.NoError(t, w.Close())

	r, err := c.Decompress(strings.NewReader(buf.String()))
	require.NoError(t, err)
	out := make([]byte, len(payload)+64)
	total := 0
	for {
		m, rerr := r.Read(out[total:])
		total += m
		if rerr != nil {
			break
		}
	}
	assert.Equal(t, payload, out[:total])

	// Repeated Read after io.EOF and Write after Close must not panic.
	n0, e0 := r.Read(out)
	assert.Zero(t, n0)
	assert.ErrorIs(t, e0, io.EOF)
	_, wErr := w.Write([]byte("after-close"))
	assert.ErrorIs(t, wErr, io.ErrClosedPipe)
}

func TestHardeningRejectionsUpdateFiltersAndPreAuth(t *testing.T) {
	cfg := feed.DefaultConfig()
	cfg.AllowAllTransactions = true
	cfg.ResumeSlots = 8
	hub := feed.NewHub(cfg)
	defer hub.Close()

	// Seed retained slot 100 so FromSlot=100 succeeds.
	k1 := solana.PublicKey{0x51}
	hub.PublishBank(&feed.CapturedBank{
		Bank:   feed.BankID{Slot: 100, Gen: 1},
		Parent: 99,
		Meta:   &feed.BlockMeta{Bank: feed.BankID{Slot: 100, Gen: 1}, Parent: 99},
	})
	seedSub, err := hub.Subscribe(t.Context(), "seed", feed.Options{Level: bankview.Processed}, map[string]feed.Filter{"s": {Slots: true, BlockMeta: true}})
	require.NoError(t, err)
	defer seedSub.Close()
	hub.PublishBank(&feed.CapturedBank{
		Bank:   feed.BankID{Slot: 101, Gen: 2},
		Parent: 100,
		Meta:   &feed.BlockMeta{Bank: feed.BankID{Slot: 101, Gen: 2}, Parent: 100},
		Union:  hub.UnionFilter(),
	})

	tokDir := shortSocketDir(t)
	tokPath := filepath.Join(tokDir, "tok")
	require.NoError(t, os.WriteFile(tokPath, []byte("secret-tap-token\n"), 0o600))
	sock := "unix://" + filepath.Join(tokDir, "h.sock")

	srv, err := NewServer(hub, nil, Config{Listen: sock, TokenFile: tokPath})
	require.NoError(t, err)
	srv.Start()
	defer srv.Stop()

	// Unauthenticated unary RPC rejected cleanly (InTapHandle).
	rawConn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer rawConn.Close()
	rawClient := geyserpb.NewGeyserClient(rawConn)
	_, err = rawClient.Ping(t.Context(), &geyserpb.PingRequest{Count: 1})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	authCtx := metadata.AppendToOutgoingContext(t.Context(), "x-token", "secret-tap-token")
	// Reject oversized slice list, oversized base58, duplicate datasize, and vote-only all-tx.
	stBad1, err := rawClient.Subscribe(authCtx)
	require.NoError(t, err)
	tooManySlices := make([]*geyserpb.SubscribeRequestAccountsDataSlice, maxAccountSliceCount+1)
	for i := range tooManySlices {
		tooManySlices[i] = &geyserpb.SubscribeRequestAccountsDataSlice{Offset: 0, Length: 4}
	}
	require.NoError(t, stBad1.Send(&geyserpb.SubscribeRequest{
		Accounts:          map[string]*geyserpb.SubscribeRequestFilterAccounts{"a": {Account: []string{k1.String()}}},
		AccountsDataSlice: tooManySlices,
	}))
	_, err = stBad1.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	stBad2, err := rawClient.Subscribe(authCtx)
	require.NoError(t, err)
	require.NoError(t, stBad2.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"a": {Account: []string{strings.Repeat("1", 100)}},
		},
	}))
	_, err = stBad2.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	stBad3, err := rawClient.Subscribe(authCtx)
	require.NoError(t, err)
	require.NoError(t, stBad3.Send(&geyserpb.SubscribeRequest{
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"a": {
				Account: []string{k1.String()},
				Filters: []*geyserpb.SubscribeRequestFilterAccountsFilter{
					{Filter: &geyserpb.SubscribeRequestFilterAccountsFilter_Datasize{Datasize: 10}},
					{Filter: &geyserpb.SubscribeRequestFilterAccountsFilter_Datasize{Datasize: 20}},
				},
			},
		},
	}))
	_, err = stBad3.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// Note: vote-only all-transactions is permitted when AllowAllTransactions=true
	// (validated in TestVoteOnlyAllTransactionsAndBlocksOwnerMatching) and rejected
	// when AllowAllTransactions=false.
	stBad4, err := rawClient.Subscribe(authCtx)
	require.NoError(t, err)
	badSig := "not-valid-base58!!!"
	require.NoError(t, stBad4.Send(&geyserpb.SubscribeRequest{
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{
			"bad_sig": {Signature: &badSig},
		},
	}))
	_, err = stBad4.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// Open with FromSlot=101, send Ping with Commitment=PROCESSED, then UpdateFilters without FromSlot.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stOK, err := rawClient.Subscribe(metadata.AppendToOutgoingContext(ctx, "x-token", "secret-tap-token"))
	require.NoError(t, err)
	from101 := uint64(101)
	proc := geyserpb.CommitmentLevel_PROCESSED
	require.NoError(t, stOK.Send(&geyserpb.SubscribeRequest{
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{"m": {}},
		Commitment: &proc,
		FromSlot:   &from101,
	}))
	// Receive replay 101 BlockMeta
	u101, rerr := stOK.Recv()
	require.NoError(t, rerr)
	require.NotNil(t, u101.GetBlockMeta())
	assert.Equal(t, uint64(101), u101.GetBlockMeta().Slot)
	// Ping carrying Commitment must return Pong cleanly without erroring stream.
	require.NoError(t, stOK.Send(&geyserpb.SubscribeRequest{
		Ping:       &geyserpb.SubscribeRequestPing{Id: 77},
		Commitment: &proc,
	}))
	pongUpd, err := stOK.Recv()
	require.NoError(t, err)
	require.NotNil(t, pongUpd.GetPong())
	assert.Equal(t, int32(77), pongUpd.GetPong().Id)

	// Dynamic UpdateFilters with nil FromSlot on a FromSlot-opened stream must succeed.
	require.NoError(t, stOK.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s2": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 78},
	}))
	pongUpd2, err := stOK.Recv()
	require.NoError(t, err)
	require.NotNil(t, pongUpd2.GetPong())
	assert.Equal(t, int32(78), pongUpd2.GetPong().Id)
}

func makeSignedV1Tx(t *testing.T) *solana.Transaction {
	t.Helper()
	payer, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	dest := solana.PublicKey{0x66}
	tx, err := solana.NewTransaction(
		[]solana.Instruction{
			system.NewTransferInstruction(250, payer.PublicKey(), dest).Build(),
		},
		solana.Hash{0x12, 0x34},
		solana.TransactionPayer(payer.PublicKey()),
	)
	require.NoError(t, err)
	_, err = tx.Message.SetVersion(solana.MessageVersionV1)
	require.NoError(t, err)
	_, err = tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		if pk == payer.PublicKey() {
			return &payer
		}
		return nil
	})
	require.NoError(t, err)
	return tx
}

func TestSubscribeReplayInfoEntriesAllAccountsAndTxV1(t *testing.T) {
	hub := feed.NewHub(feed.Config{
		AllowAllTransactions: true,
		AllowAllAccounts:     true,
		StreamIntraSlot:      true,
		ResumeSlots:          16,
		MaxSubscribers:       8,
		SubscriberQueueMB:    2,
		MaxBankCaptureMB:     16,
	})
	bv := &bankview.Publisher{}
	sock := "unix://" + filepath.Join(shortSocketDir(t), "richat-compat.sock")
	srv, err := NewServer(hub, bv, Config{Listen: sock, Version: "0.9.0-test"})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(func() {
		srv.Stop()
		hub.Close()
	})

	conn, err := grpc.NewClient(sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	client := geyserpb.NewGeyserClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Before any bank is captured, FirstAvailable is unset.
	ri0, err := client.SubscribeReplayInfo(ctx, &geyserpb.SubscribeReplayInfoRequest{})
	require.NoError(t, err)
	assert.Nil(t, ri0.FirstAvailable)

	// Open a Richat dragons_mouth-style subscription: empty Accounts{}, Slots{interslot_updates: true},
	// empty Transactions{}, BlocksMeta{}, Entry{}.
	fbc := false
	interslot := true
	proc := geyserpb.CommitmentLevel_PROCESSED
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Commitment: &proc,
		Accounts: map[string]*geyserpb.SubscribeRequestFilterAccounts{
			"": {},
		},
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"": {FilterByCommitment: &fbc, InterslotUpdates: &interslot},
		},
		Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{
			"": {},
		},
		BlocksMeta: map[string]*geyserpb.SubscribeRequestFilterBlocksMeta{
			"": {},
		},
		Entry: map[string]*geyserpb.SubscribeRequestFilterEntry{
			"": {},
		},
		Ping: &geyserpb.SubscribeRequestPing{Id: 303},
	}))
	pong, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, pong.GetPong())

	require.Eventually(t, func() bool {
		u := hub.UnionFilter()
		return u != nil && u.HasAccountInterest() && u.HasTxInterest() && u.HasBlockMetaInterest() && u.HasEntryInterest()
	}, 2*time.Second, 5*time.Millisecond)

	txV1 := makeSignedV1Tx(t)
	bankID := feed.BankID{Slot: 205, Gen: 1}
	entryHash := solana.Hash{0xAB, 0xCD}
	acctKey := solana.PublicKey{0x77}
	hub.PublishBank(&feed.CapturedBank{
		Bank:       bankID,
		Parent:     204,
		BlockID:    solana.Hash{0x88},
		HasBlockID: true,
		Union:      hub.UnionFilter(),
		Meta: &feed.BlockMeta{
			Bank:         bankID,
			Parent:       204,
			Blockhash:    solana.Hash{0x88},
			TxCount:      1,
			EntriesCount: 1,
		},
		Entries: []feed.EntryEvent{
			{
				Bank:                     bankID,
				Index:                    0,
				NumHashes:                16,
				Hash:                     entryHash,
				ExecutedTransactionCount: 1,
				StartingTransactionIndex: 0,
			},
		},
		Txs: []feed.TxEvent{
			{
				Bank:         bankID,
				Index:        0,
				Signature:    txV1.Signatures[0],
				Tx:           txV1,
				Fee:          5000,
				ComputeUnits: 300,
				PreBalances:  []uint64{10_000, 0},
				PostBalances: []uint64{4_750, 250},
			},
		},
		Accounts: []feed.AccountEvent{
			{
				Bank:         bankID,
				Pubkey:       acctKey,
				Lamports:     4_750,
				Owner:        solana.SystemProgramID,
				WriteVersion: (uint64(1) << 62) | 1,
				TxIndex:      0,
				Signature:    txV1.Signatures[0],
			},
		},
	})

	var gotAcct, gotTxV1, gotEntry, gotMeta, gotCompleted, gotProcessed bool
	for !(gotAcct && gotTxV1 && gotEntry && gotMeta && gotCompleted && gotProcessed) {
		upd, rerr := stream.Recv()
		require.NoError(t, rerr)
		switch u := upd.UpdateOneof.(type) {
		case *geyserpb.SubscribeUpdate_Account:
			gotAcct = true
			assert.Equal(t, acctKey[:], u.Account.Account.Pubkey)
		case *geyserpb.SubscribeUpdate_Transaction:
			gotTxV1 = true
			assert.True(t, u.Transaction.Transaction.Transaction.Message.Versioned)
			assert.Empty(t, u.Transaction.Transaction.Transaction.Message.AddressTableLookups)
			assert.Equal(t, txV1.Signatures[0][:], u.Transaction.Transaction.Signature)
		case *geyserpb.SubscribeUpdate_Entry:
			gotEntry = true
			assert.Equal(t, uint64(205), u.Entry.Slot)
			assert.Equal(t, uint64(16), u.Entry.NumHashes)
			assert.Equal(t, entryHash[:], u.Entry.Hash)
			assert.Equal(t, uint64(1), u.Entry.ExecutedTransactionCount)
		case *geyserpb.SubscribeUpdate_BlockMeta:
			gotMeta = true
		case *geyserpb.SubscribeUpdate_Slot:
			if u.Slot.Status == geyserpb.SlotStatus_SLOT_COMPLETED {
				gotCompleted = true
			} else if u.Slot.Status == geyserpb.SlotStatus_SLOT_PROCESSED {
				gotProcessed = true
			}
		}
	}

	// After bank capture, SubscribeReplayInfo advertises first_available = 205.
	ri1, err := client.SubscribeReplayInfo(ctx, &geyserpb.SubscribeReplayInfoRequest{})
	require.NoError(t, err)
	require.NotNil(t, ri1.FirstAvailable)
	assert.Equal(t, uint64(205), *ri1.FirstAvailable)

	// Verify tonic/richat-style bidi client that awaits response Header() BEFORE Send(req).
	stHdr, err := client.Subscribe(ctx)
	require.NoError(t, err)
	hdrDone := make(chan error, 1)
	go func() {
		_, herr := stHdr.Header()
		hdrDone <- herr
	}()
	select {
	case herr := <-hdrDone:
		require.NoError(t, herr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for immediate Subscribe response headers")
	}
	require.NoError(t, stHdr.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 909},
	}))
	pongHdr, err := stHdr.Recv()
	require.NoError(t, err)
	assert.Equal(t, int32(909), pongHdr.GetPong().Id)
}

func TestFirstShredReceivedAndConfirmedWire(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "shred.sock")
	hub, _, _, client := newTestServerEnv(t, sock, "", false)
	ctx := context.Background()

	fbcFalse := false
	interslotTrue := true
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"all_slots": {
				FilterByCommitment: &fbcFalse,
				InterslotUpdates:   &interslotTrue,
			},
		},
	}))
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	interslotFalse := false
	streamNoInterslot, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, streamNoInterslot.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"processed_only": {
				FilterByCommitment: &fbcFalse,
				InterslotUpdates:   &interslotFalse,
			},
		},
	}))
	require.Eventually(t, func() bool { return hub.Metrics().ActiveSubscribers.Load() == 2 }, 2*time.Second, 10*time.Millisecond)

	// 1. FirstShredReceived emitted only to interslot=true stream with Parent == nil.
	hub.MarkFirstShred(301)
	hub.MarkFirstShred(301)
	updShred, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, updShred.GetSlot())
	assert.Equal(t, uint64(301), updShred.GetSlot().Slot)
	assert.Nil(t, updShred.GetSlot().Parent)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED, updShred.GetSlot().Status)

	// 2. Publish sealed bank 301 and confirm via verified MarkConfirmed -> SLOT_CONFIRMED.
	bh301 := solana.Hash{0x31}
	hub.PublishBank(&feed.CapturedBank{
		Bank:      feed.BankID{Slot: 301, Gen: 1},
		Parent:    300,
		Blockhash: bh301,
		Union:     hub.UnionFilter(),
	})
	var sawCompleted, sawProcessed bool
	for !(sawCompleted && sawProcessed) {
		upd, rerr := stream.Recv()
		require.NoError(t, rerr)
		if sl := upd.GetSlot(); sl != nil {
			if sl.Status == geyserpb.SlotStatus_SLOT_COMPLETED {
				sawCompleted = true
			} else if sl.Status == geyserpb.SlotStatus_SLOT_PROCESSED {
				sawProcessed = true
			}
		}
	}
	hub.MarkConfirmed(301, bh301)
	updConf, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, updConf.GetSlot())
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CONFIRMED, updConf.GetSlot().Status)

	// SuppressInterslot stream sees ONLY SLOT_PROCESSED and SLOT_CONFIRMED (never FIRST_SHRED).
	uNo1, err := streamNoInterslot.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_PROCESSED, uNo1.GetSlot().Status)
	uNo2, err := streamNoInterslot.Recv()
	require.NoError(t, err)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CONFIRMED, uNo2.GetSlot().Status)

	// Finalize 301 first, then direct MarkFinalized(302) (skipping MarkNotarized) emits SLOT_CONFIRMED -> SLOT_FINALIZED.
	hub.MarkFinalized(301, solana.Hash{})
	u301Fin, err := streamNoInterslot.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(301), u301Fin.GetSlot().Slot)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_FINALIZED, u301Fin.GetSlot().Status)

	hub.PublishBank(&feed.CapturedBank{
		Bank:   feed.BankID{Slot: 302, Gen: 1},
		Parent: 301,
		Union:  hub.UnionFilter(),
	})
	for {
		upd, rerr := streamNoInterslot.Recv()
		require.NoError(t, rerr)
		if sl := upd.GetSlot(); sl != nil && sl.Slot == 302 && sl.Status == geyserpb.SlotStatus_SLOT_PROCESSED {
			break
		}
	}
	hub.MarkFinalized(302, solana.Hash{})
	uFin1, err := streamNoInterslot.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(302), uFin1.GetSlot().Slot)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_CONFIRMED, uFin1.GetSlot().Status)
	uFin2, err := streamNoInterslot.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(302), uFin2.GetSlot().Slot)
	assert.Equal(t, geyserpb.SlotStatus_SLOT_FINALIZED, uFin2.GetSlot().Status)
}

func TestServerStopGracefulFlushesTailBatch(t *testing.T) {
	sock := "unix://" + filepath.Join(shortSocketDir(t), "graceful.sock")
	hub, _, srv, client := newTestServerEnv(t, sock, "", false)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			"s": {},
		},
	}))

	// Wait for subscription to register so union is active.
	require.Eventually(t, func() bool {
		return hub.Metrics().ActiveSubscribers.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	const totalSlots = 30
	u := hub.UnionFilter()
	for i := uint64(1); i <= totalSlots; i++ {
		hub.PublishBank(&feed.CapturedBank{
			Bank:   feed.BankID{Slot: 500 + i, Gen: 1},
			Parent: 499 + i,
			Union:  u,
		})
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		srv.StopGraceful(3*time.Second, func() {
			hub.CloseGraceful(3 * time.Second)
		})
	}()

	var maxProcessed uint64
	for {
		upd, rerr := stream.Recv()
		if rerr != nil {
			break
		}
		if sl := upd.GetSlot(); sl != nil && sl.Status == geyserpb.SlotStatus_SLOT_PROCESSED {
			if sl.Slot > maxProcessed {
				maxProcessed = sl.Slot
			}
			if maxProcessed == 500+totalSlots {
				cancel()
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	<-stopDone
	require.Equal(t, uint64(500+totalSlots), maxProcessed, "graceful stop must flush every published tail slot before closing")
}
