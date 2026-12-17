package grpc

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestZstdDecompressLargeStreamFallsBackAndCapsBomb(t *testing.T) {
	comp := zstdCompressor{}

	// 5 MiB of zeros compresses to a few hundred bytes, exceeding the 4 MiB
	// one-shot fast-path cap (zstdOneShotMaxOutBytes) and exercising the
	// streaming fallback reader cleanly without leaking pooled decoders.
	const payloadSize = 5 << 20
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	compressed := enc.EncodeAll(make([]byte, payloadSize), nil)
	require.NoError(t, enc.Close())

	r, err := comp.Decompress(bytes.NewReader(compressed))
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Len(t, got, payloadSize)

	// Calling Decompress repeatedly with invalid data must fail cleanly and not
	// leak or corrupt pooled decoders.
	for i := 0; i < 8; i++ {
		bad, err := comp.Decompress(bytes.NewReader([]byte{0x28, 0xb5, 0x2f, 0xfd, 0xff, 0x00, 0x01}))
		if err == nil {
			_, err = io.ReadAll(bad)
		}
		require.Error(t, err)
	}
}

func TestReadBoundedRegularNoFollowRejectsSymlinkAndOversize(t *testing.T) {
	dir := t.TempDir()

	realFile := filepath.Join(dir, "real.pem")
	require.NoError(t, os.WriteFile(realFile, []byte("small-cert"), 0o600))

	data, err := readBoundedRegularNoFollow(realFile, "TLS cert", false)
	require.NoError(t, err)
	require.Equal(t, []byte("small-cert"), data)

	// Symlink must be refused via O_NOFOLLOW.
	linkPath := filepath.Join(dir, "link.pem")
	require.NoError(t, os.Symlink(realFile, linkPath))
	_, err = readBoundedRegularNoFollow(linkPath, "TLS cert", false)
	require.Error(t, err)

	// Directory must be refused.
	_, err = readBoundedRegularNoFollow(dir, "TLS cert", false)
	require.Error(t, err)

	// Oversized file (> maxTLSFileBytes) must be refused without reading unbounded data.
	bigFile := filepath.Join(dir, "big.pem")
	require.NoError(t, os.WriteFile(bigFile, make([]byte, maxTLSFileBytes+16), 0o600))
	_, err = readBoundedRegularNoFollow(bigFile, "TLS cert", false)
	require.Error(t, err)

	// World-readable private key must be refused when requireStrictPerm is true.
	looseKey := filepath.Join(dir, "loose.key")
	require.NoError(t, os.WriteFile(looseKey, []byte("secret-key"), 0o644))
	_, err = readBoundedRegularNoFollow(looseKey, "TLS key", true)
	require.Error(t, err)
}

func TestExtractSubscriberIDRejectsColonAndUnauthenticated(t *testing.T) {
	// Reject ':' delimiter in x-client-id so tenants cannot spoof scoped keys.
	mdColon := metadata.Pairs("x-client-id", "tenant:spoof", "x-token", "tokA")
	require.Empty(t, extractSubscriberID(metadata.NewIncomingContext(context.Background(), mdColon), true))
	require.Empty(t, extractSubscriberID(metadata.NewIncomingContext(context.Background(), mdColon), false))

	// Fail closed when auth is enabled but no token is present.
	mdNoTok := metadata.Pairs("x-client-id", "client-1")
	require.Empty(t, extractSubscriberID(metadata.NewIncomingContext(context.Background(), mdNoTok), true))

	// Different tokens produce distinct scoped IDs for the same x-client-id.
	idA := extractSubscriberID(metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-client-id", "client-1", "x-token", "tokA")), true)
	idB := extractSubscriberID(metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-client-id", "client-1", "x-token", "tokB")), true)
	require.NotEmpty(t, idA)
	require.NotEmpty(t, idB)
	require.NotEqual(t, idA, idB)
}

func TestRequestValidationCapsPartCountAndNameLength(t *testing.T) {
	// >64 total filter parts rejected.
	tooMany := &geyserpb.SubscribeRequest{
		Slots: make(map[string]*geyserpb.SubscribeRequestFilterSlots, 65),
	}
	for i := 0; i < 65; i++ {
		tooMany.Slots[fmt.Sprintf("s%d", i)] = &geyserpb.SubscribeRequestFilterSlots{}
	}
	_, err := parseSubscribeRequestWithLimit(tooMany, 1000)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Filter part name >128 bytes rejected.
	longName := &geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{
			strings.Repeat("a", 129): {},
		},
	}
	_, err = parseSubscribeRequestWithLimit(longName, 1000)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestTLSCertStoreReloadIfModified(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")

	writeSelfSigned := func(serial int64) {
		priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "localhost"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
		require.NoError(t, err)
		keyDER, err := x509.MarshalECPrivateKey(priv)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
		require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	}

	writeSelfSigned(1)
	_, store, err := loadServerTLSCredentials(certPath, keyPath)
	require.NoError(t, err)
	cert1, err := store.getCertificate(nil)
	require.NoError(t, err)
	leaf1, err := x509.ParseCertificate(cert1.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(1), leaf1.SerialNumber.Int64())

	// No mtime change -> no-op.
	require.NoError(t, store.reloadIfModified())

	// Rotate cert+key with a strictly newer mtime.
	writeSelfSigned(2)
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.Chtimes(certPath, future, future))
	require.NoError(t, os.Chtimes(keyPath, future, future))
	require.NoError(t, store.reloadIfModified())

	cert2, err := store.getCertificate(nil)
	require.NoError(t, err)
	leaf2, err := x509.ParseCertificate(cert2.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(2), leaf2.SerialNumber.Int64())
}

func TestPreSubscribePingLimitRejected(t *testing.T) {
	cfg := feed.DefaultConfig()
	hub := feed.NewHub(cfg)
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := geyserpb.NewGeyserClient(conn).Subscribe(ctx)
	require.NoError(t, err)

	for i := int32(1); i <= maxPreSubscribePings; i++ {
		require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{Ping: &geyserpb.SubscribeRequestPing{Id: i}}))
		upd, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, i, upd.GetPong().GetId())
	}
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{Ping: &geyserpb.SubscribeRequestPing{Id: maxPreSubscribePings + 1}}))
	_, err = stream.Recv()
	require.Error(t, err)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
}

func TestCompressorsRegisteredWithoutTestImport(t *testing.T) {
	require.NotNil(t, encoding.GetCompressor(GzipName), "production gzip compressor must be registered in compression.go")
	require.NotNil(t, encoding.GetCompressor(ZstdName), "production zstd compressor must be registered in compression.go")

	// End-to-end gzip Ping call to prove wire round-trip works.
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := geyserpb.NewGeyserClient(conn).Ping(ctx, &geyserpb.PingRequest{Count: 7}, grpc.UseCompressor(GzipName))
	require.NoError(t, err)
	require.Equal(t, int32(7), resp.GetCount())
}

func TestZstdDecompressOversizedFCSRejectsBeforeDecoding(t *testing.T) {
	comp := zstdCompressor{}

	// A 70 MiB all-zeros payload encodes to a tiny frame whose FCS header
	// declares 70 MiB (> 64 MiB zstdMaxDecompressSize). Header pre-flight must
	// reject it immediately without allocating or decompressing.
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	compressed := enc.EncodeAll(make([]byte, 70<<20), nil)
	require.NoError(t, enc.Close())

	_, err = comp.Decompress(bytes.NewReader(compressed))
	require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)

	// Exact (4 MiB)+1 single-segment frame must route cleanly to single-pass
	// streaming decompression without hitting WithDecoderMaxWindow(4 MiB).
	encExact, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	const exactEdge = (4 << 20) + 1
	compressedEdge := encExact.EncodeAll(make([]byte, exactEdge), nil)
	require.NoError(t, encExact.Close())
	rEdge, err := comp.Decompress(bytes.NewReader(compressedEdge))
	require.NoError(t, err)
	gotEdge, err := io.ReadAll(rEdge)
	require.NoError(t, err)
	require.Len(t, gotEdge, exactEdge)

	// Streaming (unknown-FCS) frame > 4 MiB routes directly to single-pass
	// streaming reader and succeeds for valid payloads <= 64 MiB.
	var streamBuf bytes.Buffer
	sw, err := zstd.NewWriter(&streamBuf)
	require.NoError(t, err)
	const streamSize = 5 << 20
	_, err = sw.Write(make([]byte, streamSize))
	require.NoError(t, err)
	require.NoError(t, sw.Close())

	r, err := comp.Decompress(bytes.NewReader(streamBuf.Bytes()))
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Len(t, got, streamSize)
}

func TestTLSCertStoreReloadSameMtimePermAndSymlink(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")

	writeSelfSigned := func(serial int64) {
		priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "localhost"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
		require.NoError(t, err)
		keyDER, err := x509.MarshalECPrivateKey(priv)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
		require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	}

	writeSelfSigned(10)
	certInfo1, err := os.Stat(certPath)
	require.NoError(t, err)
	keyInfo1, err := os.Stat(keyPath)
	require.NoError(t, err)

	_, store, err := loadServerTLSCredentials(certPath, keyPath)
	require.NoError(t, err)

	// Rotate cert+key while preserving the exact original mtime.
	writeSelfSigned(20)
	require.NoError(t, os.Chtimes(certPath, certInfo1.ModTime(), certInfo1.ModTime()))
	require.NoError(t, os.Chtimes(keyPath, keyInfo1.ModTime(), keyInfo1.ModTime()))
	require.NoError(t, store.reloadIfModified())

	cert2, err := store.getCertificate(nil)
	require.NoError(t, err)
	leaf2, err := x509.ParseCertificate(cert2.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, int64(20), leaf2.SerialNumber.Int64())

	// Widening key permissions (same mtime/size) must be detected and rejected.
	require.NoError(t, os.Chmod(keyPath, 0o644))
	err = store.reloadIfModified()
	require.Error(t, err)
	require.Contains(t, err.Error(), "too permissive")
	require.NoError(t, os.Chmod(keyPath, 0o600))

	// Replacing cert with a symlink must be detected and rejected via O_NOFOLLOW.
	otherCert := filepath.Join(dir, "other.crt")
	rawCert, err := os.ReadFile(certPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(otherCert, rawCert, 0o600))
	require.NoError(t, os.Remove(certPath))
	require.NoError(t, os.Symlink(otherCert, certPath))
	require.Error(t, store.reloadIfModified())
}

func TestPanicRecoveryInterceptors(t *testing.T) {
	resp, err := unaryPanicRecoveryInterceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/geyser.Geyser/Ping"}, func(context.Context, any) (any, error) {
		panic("boom unary")
	})
	require.Nil(t, resp)
	require.Equal(t, codes.Internal, status.Code(err))

	err = streamPanicRecoveryInterceptor(nil, nil, &grpc.StreamServerInfo{FullMethod: "/geyser.Geyser/Subscribe"}, func(any, grpc.ServerStream) error {
		panic("boom stream")
	})
	require.Equal(t, codes.Internal, status.Code(err))
}

func TestMaxConnectionsLimitAndActiveStreamSurvivesIdleTimeout(t *testing.T) {
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{
		Listen:            "127.0.0.1:0",
		MaxConnections:    2,
		MaxConnectionIdle: 150 * time.Millisecond,
		PingInterval:      -1,
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	// Open 1 active Yellowstone Subscribe stream and verify MaxConnectionIdle
	// does NOT disconnect it while it receives zero matching events.
	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := geyserpb.NewGeyserClient(conn)
	stream, err := client.Subscribe(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	upd, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(1), upd.GetPong().GetId())

	// Wait > 2x MaxConnectionIdle with zero traffic, then verify stream is still alive.
	time.Sleep(350 * time.Millisecond)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{Ping: &geyserpb.SubscribeRequestPing{Id: 2}}))
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(2), upd.GetPong().GetId())

	// Verify MaxConnections=2 blocks a 3rd raw TCP connection from completing a
	// gRPC call while 2 connections are held (1 gRPC conn + 1 raw TCP conn).
	rawConn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
	require.NoError(t, err)
	defer rawConn.Close()

	// Give Accept() a brief moment to acquire the 2nd semaphore slot.
	time.Sleep(30 * time.Millisecond)
	conn3, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn3.Close() })
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer shortCancel()
	_, err = geyserpb.NewGeyserClient(conn3).Ping(shortCtx, &geyserpb.PingRequest{Count: 1})
	require.Error(t, err, "3rd connection must be blocked while MaxConnections=2 slots are occupied")

	// Closing rawConn frees a slot so conn3 immediately succeeds.
	require.NoError(t, rawConn.Close())
	okCtx, okCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer okCancel()
	resp, err := geyserpb.NewGeyserClient(conn3).Ping(okCtx, &geyserpb.PingRequest{Count: 9})
	require.NoError(t, err)
	require.Equal(t, int32(9), resp.GetCount())
}

func TestCoalescedFilterUpdatePreservesPendingPingOnImmediatePinglessUpdate(t *testing.T) {
	hub := feed.NewHub(feed.DefaultConfig())
	t.Cleanup(hub.Close)
	srv, err := NewServer(hub, nil, Config{
		Listen:              "127.0.0.1:0",
		FilterApplyInterval: 80 * time.Millisecond,
		PingInterval:        -1,
	})
	require.NoError(t, err)
	srv.Start()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(srv.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := geyserpb.NewGeyserClient(conn).Subscribe(ctx)
	require.NoError(t, err)

	// Initial subscribe.
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 1},
	}))
	upd, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(1), upd.GetPong().GetId())

	// Update 1 applies immediately and arms lastFilterApply.
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s1": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 2},
	}))
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(2), upd.GetPong().GetId())

	// Update 2 arrives immediately inside FilterApplyInterval -> coalesced with pendingPing=42.
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s2": {}},
		Ping:  &geyserpb.SubscribeRequestPing{Id: 42},
	}))
	// Wait right to the edge and send ping-less Update 3; whether Update 3 beats
	// the timer or lands right after it, Pong(42) must ALWAYS arrive.
	time.Sleep(85 * time.Millisecond)
	require.NoError(t, stream.Send(&geyserpb.SubscribeRequest{
		Slots: map[string]*geyserpb.SubscribeRequestFilterSlots{"s3": {}},
	}))
	upd, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, int32(42), upd.GetPong().GetId())
}

func TestUDSBindPreservesSiblingTmpAndLocks0600In0755Dir(t *testing.T) {
	// Use a short /tmp path so the private 0700 staging socket fits inside
	// macOS's 104-byte sockaddr_un.sun_path limit.
	dir, err := os.MkdirTemp("/tmp", "mfu")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.Chmod(dir, 0o755))

	sockPath := filepath.Join(dir, "f.sock")
	siblingTmp := sockPath + ".tmp"
	require.NoError(t, os.WriteFile(siblingTmp, []byte("keep-me"), 0o600))

	target, err := parseListenTarget("unix://" + sockPath)
	require.NoError(t, err)
	lis, cleanup, err := bindListenTarget(target, 16)
	require.NoError(t, err)
	defer func() {
		_ = lis.Close()
		cleanup()
	}()

	// Pre-existing regular file at sockPath+".tmp" must remain untouched.
	got, err := os.ReadFile(siblingTmp)
	require.NoError(t, err)
	require.Equal(t, []byte("keep-me"), got)

	info, err := os.Lstat(sockPath)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSocket)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}
