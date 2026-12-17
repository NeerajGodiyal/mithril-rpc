package grpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/net/netutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

const maxTokenFileBytes = 64 << 10

type listenTarget struct {
	network    string
	address    string
	isUnix     bool
	isLoopback bool
}

func parseListenTarget(listen string) (listenTarget, error) {
	listen = strings.TrimSpace(listen)
	if listen == "" {
		return listenTarget{}, fmt.Errorf("feed gRPC listen address cannot be empty")
	}
	if strings.HasPrefix(listen, "unix://") {
		p := strings.TrimPrefix(listen, "unix://")
		if p == "" || strings.HasPrefix(p, "@") || strings.ContainsRune(p, 0) {
			return listenTarget{}, fmt.Errorf("invalid feed unix socket path %q", listen)
		}
		return listenTarget{network: "unix", address: p, isUnix: true}, nil
	}
	if strings.HasPrefix(listen, "unix:") {
		p := strings.TrimPrefix(listen, "unix:")
		if p == "" || strings.HasPrefix(p, "@") || strings.ContainsRune(p, 0) {
			return listenTarget{}, fmt.Errorf("invalid feed unix socket path %q", listen)
		}
		return listenTarget{network: "unix", address: p, isUnix: true}, nil
	}
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return listenTarget{}, fmt.Errorf("invalid feed listen address %q: %w", listen, err)
	}
	return listenTarget{
		network:    "tcp",
		address:    listen,
		isLoopback: isLoopbackHost(host),
	}, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type tokenFileMeta struct {
	modUnixNano int64
	size        int64
	digest      [32]byte
}

func loadAuthTokensWithMeta(tokenFile string, required bool) ([][32]byte, tokenFileMeta, error) {
	tokenFile = strings.TrimSpace(tokenFile)
	if tokenFile == "" {
		if required {
			return nil, tokenFileMeta{}, fmt.Errorf("feed listener on non-loopback address requires feed.token_file (fail closed)")
		}
		return nil, tokenFileMeta{}, nil
	}
	raw, info, err := readBoundedRegularNoFollowWithMeta(tokenFile, "feed.token_file", maxTokenFileBytes, true)
	if err != nil {
		return nil, tokenFileMeta{}, err
	}
	lines := bytes.Split(raw, []byte("\n"))
	digests := make([][32]byte, 0, len(lines))
	for _, line := range lines {
		tok := bytes.TrimSpace(line)
		if len(tok) > 0 {
			digests = append(digests, sha256.Sum256(tok))
		}
	}
	if len(digests) == 0 {
		return nil, tokenFileMeta{}, fmt.Errorf("feed.token_file %q is empty", tokenFile)
	}
	meta := tokenFileMeta{
		modUnixNano: info.ModTime().UnixNano(),
		size:        info.Size(),
		digest:      sha256.Sum256(raw),
	}
	return digests, meta, nil
}

type tlsCertStore struct {
	certFile       string
	keyFile        string
	reloadMu       sync.Mutex
	cur            atomic.Pointer[tls.Certificate]
	lastCertDigest [32]byte
	lastKeyDigest  [32]byte
}

const maxTLSFileBytes = 1 << 20

func readBoundedRegularNoFollow(path, label string, requireStrictPerm bool) ([]byte, error) {
	raw, _, err := readBoundedRegularNoFollowWithMeta(path, label, maxTLSFileBytes, requireStrictPerm)
	return raw, err
}

func readBoundedRegularNoFollowWithMeta(path, label string, maxBytes int, requireStrictPerm bool) ([]byte, os.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s %q: %w", label, path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("stat %s %q: %w", label, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s %q must be a regular file", label, path)
	}
	if requireStrictPerm && info.Mode().Perm()&0o077 != 0 {
		return nil, nil, fmt.Errorf("%s %q permissions %#o are too permissive (require 0600 or 0400)", label, path, info.Mode().Perm())
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return nil, nil, fmt.Errorf("read %s %q: %w", label, path, err)
	}
	if len(raw) > maxBytes {
		return nil, nil, fmt.Errorf("%s %q exceeds maximum size (%d bytes)", label, path, maxBytes)
	}
	return raw, info, nil
}

type tlsPairMeta struct {
	certDigest [32]byte
	keyDigest  [32]byte
}

func readTLSKeyPairBytes(certFile, keyFile string) (certPEM, keyPEM []byte, meta tlsPairMeta, err error) {
	keyPEM, _, err = readBoundedRegularNoFollowWithMeta(keyFile, "feed.tls_key_file", maxTLSFileBytes, true)
	if err != nil {
		return nil, nil, tlsPairMeta{}, err
	}
	certPEM, _, err = readBoundedRegularNoFollowWithMeta(certFile, "feed.tls_cert_file", maxTLSFileBytes, false)
	if err != nil {
		return nil, nil, tlsPairMeta{}, err
	}
	meta = tlsPairMeta{
		certDigest: sha256.Sum256(certPEM),
		keyDigest:  sha256.Sum256(keyPEM),
	}
	return certPEM, keyPEM, meta, nil
}

func loadTLSKeyPairValidated(certFile, keyFile string) (*tls.Certificate, tlsPairMeta, error) {
	certPEM, keyPEM, meta, err := readTLSKeyPairBytes(certFile, keyFile)
	if err != nil {
		return nil, tlsPairMeta{}, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, tlsPairMeta{}, fmt.Errorf("parse feed TLS keypair: %w", err)
	}
	return &cert, meta, nil
}

func (s *tlsCertStore) getCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return s.cur.Load(), nil
}

func (s *tlsCertStore) storeLocked(cert *tls.Certificate, m tlsPairMeta) {
	s.cur.Store(cert)
	s.lastCertDigest = m.certDigest
	s.lastKeyDigest = m.keyDigest
}

func (s *tlsCertStore) reload() error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	cert, meta, err := loadTLSKeyPairValidated(s.certFile, s.keyFile)
	if err != nil {
		return err
	}
	s.storeLocked(cert, meta)
	return nil
}

func (s *tlsCertStore) reloadIfModified() error {
	if s == nil {
		return nil
	}
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	// Always open via O_NOFOLLOW and validate regular-file / 0600 key permissions
	// rather than stat-gating via os.Stat (which follows symlinks and misses
	// same-mtime/same-size rotations or chmod permission widenings).
	certPEM, keyPEM, meta, err := readTLSKeyPairBytes(s.certFile, s.keyFile)
	if err != nil {
		return err
	}
	if meta.certDigest == s.lastCertDigest && meta.keyDigest == s.lastKeyDigest {
		return nil
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("parse feed TLS keypair: %w", err)
	}
	s.storeLocked(&cert, meta)
	return nil
}

// loadServerTLSCredentials validates TLS key file permissions (0600/0400,
// O_NOFOLLOW), enforces TLS 1.2 minimum version, and supports zero-downtime
// certificate rotation via GetCertificate.
func loadServerTLSCredentials(certFile, keyFile string) (credentials.TransportCredentials, *tlsCertStore, error) {
	cert, meta, err := loadTLSKeyPairValidated(certFile, keyFile)
	if err != nil {
		return nil, nil, err
	}
	store := &tlsCertStore{certFile: certFile, keyFile: keyFile}
	store.storeLocked(cert, meta)
	creds := credentials.NewTLS(&tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: store.getCertificate,
	})
	return creds, store, nil
}

func bindListenTarget(t listenTarget, maxConns int) (net.Listener, func(), error) {
	wrapListener := func(raw net.Listener) net.Listener {
		// LimitListener MUST wrap tunedListener on the outside so tunedListener
		// still sees concrete *net.TCPConn / *net.UnixConn and semaphore waits
		// happen before Accept() + socket buffer tuning.
		tuned := &tunedListener{Listener: raw}
		if maxConns > 0 {
			return netutil.LimitListener(tuned, maxConns)
		}
		return tuned
	}
	if t.isUnix {
		dir := filepath.Dir(t.address)
		dirInfo, statErr := os.Stat(dir)
		dirMissing := os.IsNotExist(statErr)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, nil, fmt.Errorf("create feed socket directory %q: %w", dir, err)
		}
		if dirMissing {
			if err := os.Chmod(dir, 0o700); err != nil {
				return nil, nil, fmt.Errorf("chmod feed socket directory %q: %w", dir, err)
			}
		} else if statErr == nil && dirInfo.Mode().Perm()&0o022 != 0 {
			return nil, nil, fmt.Errorf("feed socket directory %q permissions %#o are group/world writable (use a 0700 directory)", dir, dirInfo.Mode().Perm())
		}
		if info, err := os.Lstat(t.address); err == nil {
			if info.Mode()&os.ModeSocket == 0 {
				return nil, nil, fmt.Errorf("refusing to remove non-socket path at %q", t.address)
			}
		} else if !os.IsNotExist(err) {
			return nil, nil, fmt.Errorf("lstat feed socket %q: %w", t.address, err)
		}
		// Bind inside a private 0700 temp directory (atomic regardless of process
		// umask), chmod 0600, then atomically rename into place so there is zero
		// window where a non-owner can connect even if dir is 0755 and no
		// predictable ".tmp" sibling file is ever touched.
		tmpDir, tmpErr := os.MkdirTemp(dir, ".s*")
		var lis net.Listener
		var err error
		if tmpErr == nil {
			tmpSock := filepath.Join(tmpDir, "s")
			lis, err = net.Listen("unix", tmpSock)
			if err != nil {
				_ = os.RemoveAll(tmpDir)
			} else {
				if ul, ok := lis.(*net.UnixListener); ok {
					ul.SetUnlinkOnClose(false)
				}
				if cerr := os.Chmod(tmpSock, 0o600); cerr != nil {
					_ = lis.Close()
					_ = os.RemoveAll(tmpDir)
					return nil, nil, fmt.Errorf("chmod feed socket %q: %w", tmpSock, cerr)
				}
				if rerr := os.Rename(tmpSock, t.address); rerr != nil {
					_ = lis.Close()
					_ = os.RemoveAll(tmpDir)
					return nil, nil, fmt.Errorf("publish feed socket %q: %w", t.address, rerr)
				}
				_ = os.Remove(tmpDir)
			}
		} else {
			err = tmpErr
		}
		if err != nil {
			// Fallback when tmpSock exceeds OS sun_path length (~104B on macOS).
			// Only bind directly if dir is already strictly 0700 so there is no
			// world/group-accessible umask window before Chmod(0o600).
			dirPrivate := dirMissing || (statErr == nil && dirInfo.Mode().Perm()&0o077 == 0)
			if !dirPrivate {
				return nil, nil, fmt.Errorf("listen on unix socket %q: staging path failed (%v) and parent directory %q is not 0700", t.address, err, dir)
			}
			_ = os.Remove(t.address)
			lis, err = net.Listen("unix", t.address)
			if err != nil {
				return nil, nil, fmt.Errorf("listen on unix socket %q: %w", t.address, err)
			}
			if cerr := os.Chmod(t.address, 0o600); cerr != nil {
				_ = lis.Close()
				_ = os.Remove(t.address)
				return nil, nil, fmt.Errorf("chmod feed socket %q: %w", t.address, cerr)
			}
		}
		cleanup := func() {
			if info, lerr := os.Lstat(t.address); lerr == nil && info.Mode()&os.ModeSocket != 0 {
				_ = os.Remove(t.address)
			}
		}
		return wrapListener(lis), cleanup, nil
	}
	lis, err := net.Listen("tcp", t.address)
	if err != nil {
		return nil, nil, fmt.Errorf("listen on %q: %w", t.address, err)
	}
	return wrapListener(lis), func() {}, nil
}

const feedSocketBufBytes = 4 << 20

// tunedListener raises SO_SNDBUF on accepted UDS and TCP sockets (best-effort)
// so bursty full-block streams avoid kernel send-buffer stalls. TCP leaves
// SO_RCVBUF to OS autotuning because client->server requests are tiny and
// forcing a 4 MiB receive buffer doubles pre-auth kernel memory per socket.
type tunedListener struct {
	net.Listener
}

func (l *tunedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	switch sc := c.(type) {
	case *net.UnixConn:
		_ = sc.SetWriteBuffer(feedSocketBufBytes)
		_ = sc.SetReadBuffer(feedSocketBufBytes)
	case *net.TCPConn:
		_ = sc.SetWriteBuffer(feedSocketBufBytes)
		_ = sc.SetNoDelay(true)
	}
	return c, nil
}

type tokenStore struct {
	path     string
	required bool
	tokens   atomic.Pointer[[][32]byte]

	reloadMu sync.Mutex
	lastMeta tokenFileMeta
}

func newTokenStore(path string, required bool, initial [][32]byte, meta tokenFileMeta) *tokenStore {
	ts := &tokenStore{
		path:     strings.TrimSpace(path),
		required: required,
		lastMeta: meta,
	}
	cp := initial
	ts.tokens.Store(&cp)
	return ts
}

func (ts *tokenStore) current() [][32]byte {
	if ts == nil {
		return nil
	}
	p := ts.tokens.Load()
	if p == nil {
		return nil
	}
	return *p
}

// reload re-reads token_file safely under reloadMu using FD-bound metadata and
// atomically swaps the active token digests only on full validation success.
func (ts *tokenStore) reload() error {
	if ts == nil || ts.path == "" {
		return nil
	}
	ts.reloadMu.Lock()
	defer ts.reloadMu.Unlock()
	toks, meta, err := loadAuthTokensWithMeta(ts.path, ts.required)
	if err != nil {
		return err
	}
	ts.tokens.Store(&toks)
	ts.lastMeta = meta
	return nil
}

// reloadIfModified re-opens token_file with O_NOFOLLOW + permission validation
// on every poll tick (<= 64 KiB) so same-mtime/same-size rotations, symlink
// swaps, and permission widenings are never missed.
func (ts *tokenStore) reloadIfModified() error {
	if ts == nil || ts.path == "" {
		return nil
	}
	ts.reloadMu.Lock()
	defer ts.reloadMu.Unlock()
	toks, meta, err := loadAuthTokensWithMeta(ts.path, ts.required)
	if err != nil {
		return err
	}
	if meta.digest != ts.lastMeta.digest {
		ts.tokens.Store(&toks)
	}
	ts.lastMeta = meta
	return nil
}

func checkXToken(ctx context.Context, expected [][32]byte) error {
	if len(expected) == 0 {
		return nil
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing x-token metadata")
	}
	vals := md.Get("x-token")
	if len(vals) != 1 {
		return status.Error(codes.Unauthenticated, "invalid x-token")
	}
	gotSum := sha256.Sum256([]byte(vals[0]))
	// Compare fixed 32-byte SHA-256 digests across every configured token without
	// early exit so timing reveals neither token length nor which slot matched.
	matched := 0
	for i := range expected {
		matched |= subtle.ConstantTimeCompare(gotSum[:], expected[i][:])
	}
	if matched != 1 {
		return status.Error(codes.Unauthenticated, "invalid x-token")
	}
	return nil
}

// extractSubscriberID returns a deterministic grace-lease ID when the client
// supplies a valid x-client-id metadata header (1..128 chars in [A-Za-z0-9._-]).
// Colons are forbidden so clients cannot forge cross-tenant grace prefixes.
// When token auth is enabled, the ID is scoped to a 128-bit hash of the
// client's token (failing closed to "" if x-token is missing).
func extractSubscriberID(ctx context.Context, hasAuth bool) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	ids := md.Get("x-client-id")
	if len(ids) != 1 {
		return ""
	}
	cid := strings.TrimSpace(ids[0])
	if len(cid) == 0 || len(cid) > 128 {
		return ""
	}
	for i := 0; i < len(cid); i++ {
		c := cid[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return ""
		}
	}
	if hasAuth {
		toks := md.Get("x-token")
		if len(toks) != 1 || len(toks[0]) == 0 {
			return ""
		}
		sum := sha256.Sum256([]byte(toks[0]))
		return "grpc:" + hex.EncodeToString(sum[:16]) + ":" + cid
	}
	return "grpc:" + cid
}

func unaryTokenInterceptor(store *tokenStore) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := checkXToken(ctx, store.current()); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func streamTokenInterceptor(store *tokenStore) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := checkXToken(ss.Context(), store.current()); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func tapXTokenHandle(store *tokenStore) tap.ServerInHandle {
	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		if err := checkXToken(ctx, store.current()); err != nil {
			return nil, err
		}
		return ctx, nil
	}
}
