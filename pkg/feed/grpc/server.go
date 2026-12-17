package grpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/version"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultMaxRecvMsgMB        = 4
	defaultMaxSendMsgMB        = 64
	maxProcessingAge           = 150
	defaultServerPingInterval  = 15 * time.Second
	defaultFilterApplyInterval = 100 * time.Millisecond
	initialSubscribeTimeout    = 30 * time.Second
	maxPreSubscribePings       = 64
	defaultMaxConnections      = 128
	defaultConnectionTimeout   = 10 * time.Second
	defaultMaxConnectionIdle   = 5 * time.Minute
)

// Config configures the private Yellowstone-compatible gRPC server.
type Config struct {
	Listen              string
	TokenFile           string
	TLSCertFile         string // optional native TLS certificate path
	TLSKeyFile          string // optional native TLS private key path
	MaxConnections      int    // concurrent TCP/UDS connection cap; 0 = max(128, MaxSubscribers*4)
	MaxRecvMsgMB        int
	MaxSendMsgMB        int
	Version             string
	PingInterval        time.Duration // server-initiated SubscribeUpdatePing keepalive; 0 = 15s, <0 disables
	FilterApplyInterval time.Duration // min interval between dynamic filter re-applies; 0 = 100ms, <0 disables
	TokenReloadInterval time.Duration // token_file and TLS cert hot-reload poll interval; 0 = 5s, <0 disables
	ConnectionTimeout   time.Duration // TLS/HTTP2 handshake timeout; 0 = 10s
	MaxConnectionIdle   time.Duration // idle 0-stream HTTP/2 connection timeout; 0 = 5m, <0 disables
}

func (c Config) normalized() Config {
	if c.MaxRecvMsgMB <= 0 {
		c.MaxRecvMsgMB = defaultMaxRecvMsgMB
	}
	if c.MaxSendMsgMB <= 0 {
		c.MaxSendMsgMB = defaultMaxSendMsgMB
	}
	if c.Version == "" {
		c.Version = version.Version
	}
	if c.PingInterval == 0 {
		c.PingInterval = defaultServerPingInterval
	}
	if c.FilterApplyInterval == 0 {
		c.FilterApplyInterval = defaultFilterApplyInterval
	}
	if c.TokenReloadInterval == 0 {
		c.TokenReloadInterval = 5 * time.Second
	}
	if c.ConnectionTimeout <= 0 {
		c.ConnectionTimeout = defaultConnectionTimeout
	}
	if c.MaxConnectionIdle == 0 {
		c.MaxConnectionIdle = defaultMaxConnectionIdle
	}
	return c
}

// Server serves Yellowstone gRPC subscriptions and unary queries over *feed.Hub
// and *bankview.Publisher.
type Server struct {
	geyserpb.UnimplementedGeyserServer

	hub       *feed.Hub
	bankViews *bankview.Publisher
	cfg       Config

	grpcServer  *grpc.Server
	healthSrv   *health.Server
	tokens      *tokenStore
	tlsStore    *tlsCertStore
	lis         net.Listener
	cleanupLis  func()
	wireCache   *bankWireCache
	versionJSON string

	stopCh        chan struct{}
	startOnce     sync.Once
	stopOnce      sync.Once
	activeStreams atomic.Int64
}

// NewServer binds the configured listener, enforces fail-closed non-loopback
// authentication, and prepares the gRPC server without starting Serve yet.
func NewServer(hub *feed.Hub, bankViews *bankview.Publisher, cfg Config) (*Server, error) {
	if hub == nil {
		return nil, fmt.Errorf("feed gRPC server requires a non-nil feed.Hub")
	}
	cfg = cfg.normalized()

	target, err := parseListenTarget(cfg.Listen)
	if err != nil {
		return nil, err
	}
	requireAuth := !target.isUnix && !target.isLoopback
	tokens, tokMeta, err := loadAuthTokensWithMeta(cfg.TokenFile, requireAuth)
	if err != nil {
		return nil, err
	}
	certFile := strings.TrimSpace(cfg.TLSCertFile)
	keyFile := strings.TrimSpace(cfg.TLSKeyFile)
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("both tls_cert_file and tls_key_file must be configured together")
	}
	var tlsCreds credentials.TransportCredentials
	var tlsStore *tlsCertStore
	if certFile != "" {
		creds, tstore, cerr := loadServerTLSCredentials(certFile, keyFile)
		if cerr != nil {
			return nil, cerr
		}
		tlsCreds = creds
		tlsStore = tstore
	}

	maxConns := cfg.MaxConnections
	if maxConns <= 0 {
		maxConns = max(defaultMaxConnections, hub.Config().MaxSubscribers*4)
	}
	lis, cleanup, err := bindListenTarget(target, maxConns)
	if err != nil {
		return nil, err
	}
	if !target.isUnix && len(tokens) == 0 {
		if tcpAddr, ok := lis.Addr().(*net.TCPAddr); ok && !tcpAddr.IP.IsLoopback() {
			_ = lis.Close()
			cleanup()
			return nil, fmt.Errorf("resolved non-loopback listener %s requires feed.token_file (fail closed)", tcpAddr.String())
		}
	}

	kaParams := keepalive.ServerParameters{
		Time:    30 * time.Second,
		Timeout: 10 * time.Second,
	}
	if cfg.MaxConnectionIdle > 0 {
		kaParams.MaxConnectionIdle = cfg.MaxConnectionIdle
	}
	unaryInterceptors := []grpc.UnaryServerInterceptor{unaryPanicRecoveryInterceptor}
	streamInterceptors := []grpc.StreamServerInterceptor{streamPanicRecoveryInterceptor}

	opts := []grpc.ServerOption{
		grpc.ConnectionTimeout(cfg.ConnectionTimeout),
		grpc.MaxConcurrentStreams(64),
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgMB << 20),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgMB << 20),
		grpc.KeepaliveParams(kaParams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ForceServerCodecV2(newRawOrProtoCodec()),
		grpc.InitialWindowSize(8 << 20),
		grpc.InitialConnWindowSize(32 << 20),
		grpc.WriteBufferSize(256 << 10),
		grpc.SharedWriteBuffer(false),
		grpc.ReadBufferSize(16 << 10),
	}
	if tlsCreds != nil {
		opts = append(opts, grpc.Creds(tlsCreds))
	}
	var store *tokenStore
	if len(tokens) > 0 {
		store = newTokenStore(cfg.TokenFile, requireAuth, tokens, tokMeta)
		opts = append(opts, grpc.InTapHandle(tapXTokenHandle(store)))
		unaryInterceptors = append(unaryInterceptors, unaryTokenInterceptor(store))
		streamInterceptors = append(streamInterceptors, streamTokenInterceptor(store))
	}
	opts = append(opts,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)
	gs := grpc.NewServer(opts...)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("geyser.Geyser", healthpb.HealthCheckResponse_SERVING)
	s := &Server{
		hub:         hub,
		bankViews:   bankViews,
		cfg:         cfg,
		grpcServer:  gs,
		healthSrv:   hs,
		tokens:      store,
		tlsStore:    tlsStore,
		lis:         lis,
		cleanupLis:  cleanup,
		wireCache:   newBankWireCache(),
		versionJSON: buildVersionJSON(hub.Config(), cfg.Version),
		stopCh:      make(chan struct{}),
	}
	geyserpb.RegisterGeyserServer(gs, s)
	healthpb.RegisterHealthServer(gs, hs)
	return s, nil
}

// Addr returns the bound listener address.
func (s *Server) Addr() net.Addr {
	if s == nil || s.lis == nil {
		return nil
	}
	return s.lis.Addr()
}

// ReloadTokens re-reads token_file without restarting the gRPC server.
func (s *Server) ReloadTokens() error {
	if s == nil || s.tokens == nil {
		return nil
	}
	return s.tokens.reload()
}

// ReloadTLS re-reads tls_cert_file and tls_key_file without restarting the gRPC server.
func (s *Server) ReloadTLS() error {
	if s == nil || s.tlsStore == nil {
		return nil
	}
	return s.tlsStore.reload()
}

// Start runs the gRPC server loop asynchronously in a background goroutine.
func (s *Server) Start() {
	if s == nil {
		return
	}
	s.startOnce.Do(func() {
		select {
		case <-s.stopCh:
			return
		default:
		}
		if s.tokens != nil || s.tlsStore != nil {
			go func() {
				sighupCh := make(chan os.Signal, 2)
				signal.Notify(sighupCh, syscall.SIGHUP)
				defer signal.Stop(sighupCh)
				var tickCh <-chan time.Time
				if s.cfg.TokenReloadInterval > 0 {
					tk := time.NewTicker(s.cfg.TokenReloadInterval)
					defer tk.Stop()
					tickCh = tk.C
				}
				for {
					select {
					case <-s.stopCh:
						return
					case <-sighupCh:
						if s.tokens != nil {
							if err := s.tokens.reload(); err != nil {
								mlog.Log.Warnf("feed gRPC SIGHUP token_file reload failed: %v", err)
							}
						}
						if s.tlsStore != nil {
							if err := s.tlsStore.reload(); err != nil {
								mlog.Log.Warnf("feed gRPC SIGHUP TLS cert reload failed: %v", err)
							}
						}
					case <-tickCh:
						if s.tokens != nil {
							if err := s.tokens.reloadIfModified(); err != nil {
								mlog.Log.Warnf("feed gRPC token_file hot-reload skipped: %v", err)
							}
						}
						if s.tlsStore != nil {
							if err := s.tlsStore.reloadIfModified(); err != nil {
								mlog.Log.Warnf("feed gRPC TLS cert hot-reload skipped: %v", err)
							}
						}
					}
				}
			}()
		}
		go func() {
			if err := s.grpcServer.Serve(s.lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				mlog.Log.Warnf("feed gRPC server stopped: %v", err)
			}
		}()
	})
}

// Stop stops the gRPC server immediately and cleans up any Unix socket file.
func (s *Server) Stop() {
	s.stopInternal(0, nil)
}

// StopGraceful stops accepting new RPCs, runs onDraining (typically closing the
// underlying feed Hub with a drain timeout), and waits up to timeout for active
// Subscribe handlers to flush their final HTTP/2 frames before falling back to
// an immediate Stop.
func (s *Server) StopGraceful(timeout time.Duration, onDraining func()) {
	s.stopInternal(timeout, onDraining)
}

func (s *Server) stopInternal(timeout time.Duration, onDraining func()) {
	if s == nil {
		if onDraining != nil {
			onDraining()
		}
		return
	}
	s.stopOnce.Do(func() {
		close(s.stopCh)
		defer func() {
			if s.lis != nil {
				_ = s.lis.Close()
			}
			if s.cleanupLis != nil {
				s.cleanupLis()
			}
		}()
		if s.healthSrv != nil {
			s.healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
			s.healthSrv.SetServingStatus("geyser.Geyser", healthpb.HealthCheckResponse_NOT_SERVING)
			s.healthSrv.Shutdown()
		}
		if s.grpcServer != nil {
			if timeout > 0 {
				deadline := time.Now().Add(timeout)
				done := make(chan struct{})
				go func() {
					defer close(done)
					s.grpcServer.GracefulStop()
				}()
				defer func() {
					select {
					case <-done:
					default:
						s.grpcServer.Stop()
						<-done
					}
				}()
				if onDraining != nil {
					onDraining()
				}
				rem := time.Until(deadline)
				if rem > 0 {
					timer := time.NewTimer(rem)
					select {
					case <-done:
					case <-timer.C:
						s.grpcServer.Stop()
						<-done
					}
					timer.Stop()
				} else {
					s.grpcServer.Stop()
					<-done
				}
			} else {
				defer s.grpcServer.Stop()
				if onDraining != nil {
					onDraining()
				}
			}
		} else if onDraining != nil {
			onDraining()
		}
	})
}

func mapHubError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	switch {
	case errors.Is(err, feed.ErrSlowConsumer), errors.Is(err, feed.ErrTooManySubscribers), errors.Is(err, feed.ErrGap):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, feed.ErrOutOfRange):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, feed.ErrInvalidFilter), errors.Is(err, feed.ErrFilterLimit):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, feed.ErrHubClosed):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, "internal feed error")
	}
}

// Subscribe handles bidi Yellowstone subscriptions, dynamic filter updates, and pings.
func (s *Server) Subscribe(stream grpc.BidiStreamingServer[geyserpb.SubscribeRequest, geyserpb.SubscribeUpdate]) error {
	maxStreams := int64(s.hub.Config().MaxSubscribers) * 2
	if maxStreams < 64 {
		maxStreams = 64
	}
	if s.activeStreams.Add(1) > maxStreams {
		s.activeStreams.Add(-1)
		return status.Error(codes.ResourceExhausted, "too many active streams")
	}
	defer s.activeStreams.Add(-1)

	// Flush HTTP/2 response headers immediately so clients that await headers
	// before sending the initial SubscribeRequest (e.g. tonic/richat) do not deadlock.
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	sentSincePing := false
	sendRaw := func(bufs mem.BufferSlice) error {
		err := stream.SendMsg(&rawProtoFrame{bufs: bufs})
		if err == nil {
			sentSincePing = true
		}
		return err
	}
	sendPong := func(id int32) error {
		return sendRaw(mem.BufferSlice{
			mem.SliceBuffer(encodePongFieldWire(id)),
			mem.SliceBuffer(encodeCreatedAtSuffixWire(time.Now())),
		})
	}

	type recvItem struct {
		req *geyserpb.SubscribeRequest
		err error
	}
	recvCh := make(chan recvItem, 1)
	recvDone := make(chan struct{})
	defer close(recvDone)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				mlog.Log.Errorf("feed gRPC Subscribe recv panic: %v\n%s", r, debug.Stack())
				select {
				case recvCh <- recvItem{err: status.Error(codes.Internal, "internal server error")}:
				case <-recvDone:
				}
			}
		}()
		for {
			req, rerr := stream.Recv()
			if rerr != nil {
				select {
				case recvCh <- recvItem{err: rerr}:
				case <-recvDone:
				}
				return
			}
			select {
			case recvCh <- recvItem{req: req}:
			case <-recvDone:
				return
			}
		}
	}()

	// Accept initial ping-only SubscribeRequests (Yellowstone gRPC protocol parity:
	// clients often open a stream with a Ping before sending the first filter update),
	// bounded by initialSubscribeTimeout and maxPreSubscribePings to prevent unsubscribed stream holds.
	var firstReq *geyserpb.SubscribeRequest
	var parsed *parsedSubscription
	initTimer := time.NewTimer(initialSubscribeTimeout)
	defer initTimer.Stop()
	preSubPings := 0
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-initTimer.C:
			return status.Error(codes.DeadlineExceeded, "initial subscribe request timed out")
		case item := <-recvCh:
			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					return nil
				}
				return item.err
			}
			firstReq = item.req
		}
		var err error
		parsed, err = parseSubscribeRequestWithLimit(firstReq, s.hub.Config().MaxKeysPerSubscriber)
		if err != nil {
			return err
		}
		if !parsed.isPingOnly {
			break
		}
		preSubPings++
		if preSubPings > maxPreSubscribePings {
			return status.Error(codes.ResourceExhausted, "too many pre-subscribe pings")
		}
		if err := sendPong(parsed.pingID); err != nil {
			return err
		}
	}
	initTimer.Stop()

	// Derive a deterministic scoped subscriber ID when x-client-id is supplied
	// so reconnecting clients inherit ResumeGrace; otherwise keep subID empty.
	subID := extractSubscriberID(stream.Context(), s.tokens != nil)
	sub, err := s.hub.Subscribe(stream.Context(), subID, parsed.opts, parsed.parts)
	if err != nil {
		return mapHubError(err)
	}
	defer sub.Close()

	var pingTicker *time.Ticker
	var pingCh <-chan time.Time
	sentSincePing = false
	if s.cfg.PingInterval > 0 {
		pingTicker = time.NewTicker(s.cfg.PingInterval)
		defer pingTicker.Stop()
		pingCh = pingTicker.C
	}
	type sendCompressGetter interface {
		SendCompress() string
	}
	var streamComp string
	canPrepare := false
	if sts := grpc.ServerTransportStreamFromContext(stream.Context()); sts != nil {
		if scg, ok := sts.(sendCompressGetter); ok {
			streamComp = scg.SendCompress()
			canPrepare = true
		}
	}
	sendPrepared := func(pm *grpc.PreparedMsg) error {
		err := stream.SendMsg(pm)
		if err == nil {
			sentSincePing = true
		}
		return err
	}

	// Answer an initial piggybacked ping if present.
	if firstReq.Ping != nil {
		if err := sendPong(firstReq.Ping.Id); err != nil {
			return err
		}
	}

	initCommit := parsed.commitment
	initFromSlot := parsed.fromSlot

	var lastFilterApply time.Time
	var pendingParts map[string]feed.Filter
	var pendingPing *int32
	var filterTimer *time.Timer
	var filterCh <-chan time.Time
	defer func() {
		if filterTimer != nil {
			filterTimer.Stop()
		}
	}()

	applyFilterUpdate := func(parts map[string]feed.Filter, pingID *int32) error {
		if uerr := s.hub.UpdateFilters(sub, parts); uerr != nil {
			return mapHubError(uerr)
		}
		lastFilterApply = time.Now()
		if pingID != nil {
			return sendPong(*pingID)
		}
		return nil
	}

	for {
		select {
		case <-pingCh:
			if sentSincePing {
				sentSincePing = false
				continue
			}
			if serr := sendRaw(mem.BufferSlice{
				mem.SliceBuffer(serverPingWire),
				mem.SliceBuffer(encodeCreatedAtSuffixWire(time.Now())),
			}); serr != nil {
				return serr
			}
			sentSincePing = false
		case <-filterCh:
			filterCh = nil
			if pendingParts != nil {
				p := pendingParts
				pid := pendingPing
				pendingParts = nil
				pendingPing = nil
				if err := applyFilterUpdate(p, pid); err != nil {
					return err
				}
			}
		case item := <-recvCh:
			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					// Client half-closed its send direction (CloseSend); keep
					// streaming outbound updates until context cancellation or error.
					recvCh = nil
					continue
				}
				return item.err
			}
			next, perr := parseSubscribeRequestWithLimit(item.req, s.hub.Config().MaxKeysPerSubscriber)
			if perr != nil {
				return perr
			}
			if next.hasCommit && next.commitment != initCommit {
				return status.Error(codes.InvalidArgument, "cannot change commitment level on an open Subscribe stream")
			}
			if next.isPingOnly || (item.req.Ping != nil && hasNoFilterMaps(item.req) && next.fromSlot == nil) {
				if serr := sendPong(item.req.Ping.Id); serr != nil {
					return serr
				}
				continue
			}
			if next.fromSlot != nil && !uint64PtrEqual(next.fromSlot, initFromSlot) {
				return status.Error(codes.InvalidArgument, "cannot change from_slot on an open Subscribe stream")
			}
			var pingIDPtr *int32
			if item.req.Ping != nil {
				id := item.req.Ping.Id
				pingIDPtr = &id
			}
			if s.cfg.FilterApplyInterval > 0 && !lastFilterApply.IsZero() {
				if wait := s.cfg.FilterApplyInterval - time.Since(lastFilterApply); wait > 0 {
					if pendingParts != nil {
						s.hub.Metrics().FilterUpdatesCoalesced.Add(1)
					}
					pendingParts = next.parts
					if pingIDPtr != nil {
						pendingPing = pingIDPtr
					}
					if filterTimer == nil {
						filterTimer = time.NewTimer(wait)
					} else {
						filterTimer.Reset(wait)
					}
					filterCh = filterTimer.C
					continue
				}
			}
			if filterTimer != nil {
				filterTimer.Stop()
				filterCh = nil
			}
			if pendingParts != nil {
				s.hub.Metrics().FilterUpdatesCoalesced.Add(1)
				if pingIDPtr == nil {
					pingIDPtr = pendingPing
				}
				pendingParts = nil
				pendingPing = nil
			}
			if err := applyFilterUpdate(next.parts, pingIDPtr); err != nil {
				return err
			}
		case batch, ok := <-sub.C():
			if !ok {
				if serr := sub.Err(); serr != nil {
					return mapHubError(serr)
				}
				if cerr := stream.Context().Err(); cerr != nil {
					return status.FromContextError(cerr).Err()
				}
				select {
				case item := <-recvCh:
					if item.err != nil {
						return item.err
					}
				default:
				}
				return nil
			}
			if err := s.sendBatch(batch, initCommit, stream, streamComp, canPrepare, sendRaw, sendPrepared); err != nil {
				return err
			}
		}
	}
}

func (s *Server) sendBatch(
	batch *feed.Batch,
	commit bankview.Level,
	stream grpc.ServerStream,
	streamComp string,
	canPrepare bool,
	sendRaw func(mem.BufferSlice) error,
	sendPrepared func(*grpc.PreparedMsg) error,
) error {
	if batch == nil {
		return nil
	}
	tsWire := mem.SliceBuffer(encodeCreatedAtSuffixWire(time.Now()))
	sendThree := func(a, b, c mem.Buffer) error {
		return sendRaw(mem.BufferSlice{a, b, c})
	}

	if !batch.StatusOnly {
		var entry *bankWireEntry
		metrics := s.hub.Metrics()
		if metrics.ActiveSubscribers.Load() > 1 {
			txMaxIdx := 0
			if n := len(batch.Txs); n > 0 {
				cand := max(int(batch.Txs[n-1].Index)+1, n)
				if n*4 >= cand {
					txMaxIdx = cand
				}
			}
			var acctBaseWV uint64
			acctSpan := 0
			if n := len(batch.Accounts); n > 0 {
				firstWV, lastWV := batch.Accounts[0].WriteVersion, batch.Accounts[n-1].WriteVersion
				if firstWV > 0 && lastWV >= firstWV && lastWV-firstWV < maxDenseAcctCacheSlots {
					span := int(lastWV-firstWV) + 1
					if n*4 >= span {
						acctBaseWV, acctSpan = firstWV, span
					}
				}
			}
			entry = s.wireCache.getOrCreate(batch.Bank, txMaxIdx, acctBaseWV, acctSpan)
		}
		var cacheHits, cacheMisses uint64
		recordCache := func(hit bool) {
			if hit {
				cacheHits++
			} else {
				cacheMisses++
			}
		}
		defer func() {
			if cacheHits > 0 {
				metrics.WireCacheHits.Add(cacheHits)
			}
			if cacheMisses > 0 {
				metrics.WireCacheMisses.Add(cacheMisses)
			}
		}()

		canShareAcct := !batch.AccountsDataSliced

		if len(batch.Accounts) > 0 {
			type acctPrefix struct {
				raw []byte
				buf mem.Buffer
				pg  *preparedGroup
			}
			makeAcctPrefix := func(mask feed.PartMask) acctPrefix {
				filters := acctFilterNames(batch.PartNames, mask)
				if len(filters) == 0 {
					return acctPrefix{}
				}
				raw := encodeFilterPrefixWire(filters)
				p := acctPrefix{raw: raw, buf: mem.SliceBuffer(raw)}
				if entry != nil && canPrepare && canShareAcct {
					p.pg = entry.preparedGroup(streamComp, raw)
				}
				return p
			}
			sendAcct := func(ev *feed.AccountEvent, p acctPrefix) error {
				if len(p.raw) == 0 {
					return nil
				}
				if p.pg != nil && ev.WriteVersion != 0 && len(ev.Data) <= largeAccountZeroCopyThreshold {
					pm, hit, err := p.pg.getOrBuildSmallAccount(stream, batch.Bank.Slot, ev, entry)
					if err != nil {
						return err
					}
					if pm != nil {
						recordCache(hit)
						return sendPrepared(pm)
					}
				}
				var parts wireAccountParts
				if entry != nil {
					var hit bool
					parts, hit = entry.account(batch.Bank.Slot, ev, canShareAcct)
					recordCache(hit)
				} else {
					parts = encodeAccountFieldWire(batch.Bank.Slot, ev)
				}
				bufs := make(mem.BufferSlice, 0, 5)
				bufs = append(bufs, p.buf)
				bufs = parts.appendBuffers(bufs)
				bufs = append(bufs, tsWire)
				return sendRaw(bufs)
			}
			if batch.UniformAccountMask != 0 {
				p := makeAcctPrefix(batch.UniformAccountMask)
				if len(p.raw) > 0 {
					for i := range batch.Accounts {
						if err := sendAcct(&batch.Accounts[i], p); err != nil {
							return err
						}
					}
				}
			} else {
				cache := make(map[feed.PartMask]acctPrefix, 4)
				for i := range batch.Accounts {
					mask := batch.AccountParts[i]
					if mask == 0 {
						continue
					}
					p, ok := cache[mask]
					if !ok {
						p = makeAcctPrefix(mask)
						cache[mask] = p
					}
					if err := sendAcct(&batch.Accounts[i], p); err != nil {
						return err
					}
				}
			}
		}

		if len(batch.Txs) > 0 {
			type txPrefix struct {
				txRaw []byte
				txBuf mem.Buffer
				txPG  *preparedGroup
				tsRaw []byte
				tsBuf mem.Buffer
			}
			makeTxPrefix := func(mask feed.PartMask) txPrefix {
				txFilters, tsFilters := splitTxFilterNames(batch.PartNames, mask)
				var p txPrefix
				if len(txFilters) > 0 {
					p.txRaw = encodeFilterPrefixWire(txFilters)
					p.txBuf = mem.SliceBuffer(p.txRaw)
					if entry != nil && canPrepare {
						p.txPG = entry.preparedGroup(streamComp, p.txRaw)
					}
				}
				if len(tsFilters) > 0 {
					p.tsRaw = encodeFilterPrefixWire(tsFilters)
					p.tsBuf = mem.SliceBuffer(p.tsRaw)
				}
				return p
			}
			sendTxPair := func(ev *feed.TxEvent, p txPrefix) error {
				if len(p.txRaw) > 0 {
					if p.txPG != nil {
						pm, hit, err := p.txPG.getOrBuildTx(stream, batch.Bank.Slot, ev, entry)
						if err != nil {
							return err
						}
						recordCache(hit)
						if err := sendPrepared(pm); err != nil {
							return err
						}
					} else {
						var buf mem.Buffer
						if entry != nil {
							cb, hit := entry.transactionBuf(batch.Bank.Slot, ev)
							recordCache(hit)
							buf = cb.buf
						} else {
							buf = mem.SliceBuffer(encodeTxFieldWire(batch.Bank.Slot, ev))
						}
						if err := sendThree(p.txBuf, buf, tsWire); err != nil {
							return err
						}
					}
				}
				if len(p.tsRaw) > 0 {
					var buf mem.Buffer
					if entry != nil {
						cb, hit := entry.transactionStatusBuf(ev)
						recordCache(hit)
						buf = cb.buf
					} else {
						buf = mem.SliceBuffer(encodeTxStatusFieldWire(ev))
					}
					if err := sendThree(p.tsBuf, buf, tsWire); err != nil {
						return err
					}
				}
				return nil
			}
			if batch.UniformTxMask != 0 {
				p := makeTxPrefix(batch.UniformTxMask)
				if len(p.txRaw) > 0 || len(p.tsRaw) > 0 {
					for i := range batch.Txs {
						if err := sendTxPair(&batch.Txs[i], p); err != nil {
							return err
						}
					}
				}
			} else {
				cache := make(map[feed.PartMask]txPrefix, 4)
				for i := range batch.Txs {
					mask := batch.TxParts[i]
					if mask == 0 {
						continue
					}
					p, ok := cache[mask]
					if !ok {
						p = makeTxPrefix(mask)
						cache[mask] = p
					}
					if err := sendTxPair(&batch.Txs[i], p); err != nil {
						return err
					}
				}
			}
		}

		if len(batch.Entries) > 0 {
			if eFilters := entryFilterNames(batch.EntryPartNames); len(eFilters) > 0 {
				filterWire := mem.SliceBuffer(encodeFilterPrefixWire(eFilters))
				if entry != nil {
					for _, entWire := range entry.entryList(batch.Entries) {
						if err := sendThree(filterWire, mem.SliceBuffer(entWire), tsWire); err != nil {
							return err
						}
					}
				} else {
					for i := range batch.Entries {
						if err := sendThree(filterWire, mem.SliceBuffer(encodeEntryFieldWire(&batch.Entries[i])), tsWire); err != nil {
							return err
						}
					}
				}
			}
		}

		if batch.Meta != nil {
			if mFilters := metaFilterNames(batch.MetaPartNames); len(mFilters) > 0 {
				filterRaw := encodeFilterPrefixWire(mFilters)
				sent := false
				if entry != nil && canPrepare {
					if pg := entry.preparedGroup(streamComp, filterRaw); pg != nil {
						pm, hit, err := pg.getOrBuildBlockMeta(stream, batch.Meta, entry)
						if err != nil {
							return err
						}
						if pm != nil {
							recordCache(hit)
							if err := sendPrepared(pm); err != nil {
								return err
							}
							sent = true
						}
					}
				}
				if !sent {
					var bmWire []byte
					if entry != nil {
						bmWire = entry.blockMeta(batch.Meta)
					} else {
						bmWire = encodeBlockMetaFieldWire(batch.Meta)
					}
					if err := sendThree(mem.SliceBuffer(filterRaw), mem.SliceBuffer(bmWire), tsWire); err != nil {
						return err
					}
				}
			}
		}

		for i := range batch.BlockUpdates {
			bu := &batch.BlockUpdates[i]
			bFilters := blockFilterNames(bu.PartNames)
			if len(bFilters) == 0 {
				continue
			}
			filterRaw := encodeFilterPrefixWire(bFilters)
			if entry != nil && canPrepare && bu.CacheKey != 0 {
				if pg := entry.preparedGroup(streamComp, filterRaw); pg != nil {
					pm, hit, err := pg.getOrBuildBlockUpdate(stream, bu, entry)
					if err != nil {
						return err
					}
					if pm != nil {
						recordCache(hit)
						if err := sendPrepared(pm); err != nil {
							return err
						}
						continue
					}
				}
			}
			var blkWire []byte
			if entry != nil && bu.CacheKey != 0 {
				var hit bool
				blkWire, hit = entry.blockUpdate(bu)
				recordCache(hit)
			} else {
				blkWire = encodeBlockFieldWire(bu)
			}
			if len(blkWire) > 0 {
				if err := sendThree(mem.SliceBuffer(filterRaw), mem.SliceBuffer(blkWire), tsWire); err != nil {
					return err
				}
			}
		}
	}

	if batch.Streaming || batch.Slot.Status == feed.SlotDurable {
		return nil
	}
	emitSlot := func(st geyserpb.SlotStatus) error {
		names := slotFilterNamesForStatus(batch.SlotParts, commit, st)
		if len(names) == 0 {
			return nil
		}
		return sendThree(
			mem.SliceBuffer(encodeFilterPrefixWire(names)),
			mem.SliceBuffer(encodeSlotFieldWire(batch.Slot, st)),
			tsWire,
		)
	}
	if batch.Slot.Status == feed.SlotProcessed && !batch.CompletedAlreadySent {
		if err := emitSlot(geyserpb.SlotStatus_SLOT_COMPLETED); err != nil {
			return err
		}
	}
	if batch.Slot.Status == feed.SlotFinalized && batch.ImpliedConfirmed {
		if err := emitSlot(geyserpb.SlotStatus_SLOT_CONFIRMED); err != nil {
			return err
		}
	}
	return emitSlot(encodeSlotStatus(batch.Slot.Status))
}

func uint64PtrEqual(a, b *uint64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func (s *Server) Ping(_ context.Context, req *geyserpb.PingRequest) (*geyserpb.PongResponse, error) {
	if req == nil {
		return &geyserpb.PongResponse{}, nil
	}
	return &geyserpb.PongResponse{Count: req.Count}, nil
}

func (s *Server) SubscribeReplayInfo(ctx context.Context, _ *geyserpb.SubscribeReplayInfoRequest) (*geyserpb.SubscribeReplayInfoResponse, error) {
	first, ok, err := s.hub.FirstAvailableSlot(ctx)
	if err != nil {
		return nil, mapHubError(err)
	}
	resp := &geyserpb.SubscribeReplayInfoResponse{}
	if ok {
		resp.FirstAvailable = &first
	}
	return resp, nil
}

func (s *Server) currentView(ctx context.Context, commitment *geyserpb.CommitmentLevel) (*bankview.View, error) {
	if s.bankViews == nil {
		return nil, status.Error(codes.Unavailable, "bank views unavailable")
	}
	level, err := parseCommitmentProto(commitment)
	if err != nil {
		return nil, err
	}
	var view *bankview.View
	err = s.bankViews.Do(ctx, level, 0, func(r *bankview.Read) error {
		view = r.View
		return nil
	})
	if err != nil {
		if ctxErr := status.FromContextError(err); ctxErr.Code() != codes.Unknown {
			return nil, ctxErr.Err()
		}
		return nil, status.Error(codes.Unavailable, "bank view unavailable")
	}
	return view, nil
}

func (s *Server) GetSlot(ctx context.Context, req *geyserpb.GetSlotRequest) (*geyserpb.GetSlotResponse, error) {
	var commit *geyserpb.CommitmentLevel
	if req != nil {
		commit = req.Commitment
	}
	view, err := s.currentView(ctx, commit)
	if err != nil {
		return nil, err
	}
	return &geyserpb.GetSlotResponse{Slot: view.Slot}, nil
}

func (s *Server) GetBlockHeight(ctx context.Context, req *geyserpb.GetBlockHeightRequest) (*geyserpb.GetBlockHeightResponse, error) {
	var commit *geyserpb.CommitmentLevel
	if req != nil {
		commit = req.Commitment
	}
	view, err := s.currentView(ctx, commit)
	if err != nil {
		return nil, err
	}
	if view.Slot > 0 && view.BlockHeight == 0 {
		return nil, status.Errorf(codes.Unavailable, "node has no block height available for slot %d", view.Slot)
	}
	return &geyserpb.GetBlockHeightResponse{BlockHeight: view.BlockHeight}, nil
}

func (s *Server) GetLatestBlockhash(ctx context.Context, req *geyserpb.GetLatestBlockhashRequest) (*geyserpb.GetLatestBlockhashResponse, error) {
	var commit *geyserpb.CommitmentLevel
	if req != nil {
		commit = req.Commitment
	}
	view, err := s.currentView(ctx, commit)
	if err != nil {
		return nil, err
	}
	if view.Blockhash == (solana.Hash{}) || (view.Slot > 0 && view.BlockHeight == 0) {
		return nil, status.Errorf(codes.Unavailable, "node has no blockhash context available for slot %d", view.Slot)
	}
	if view.BlockHeight > ^uint64(0)-maxProcessingAge {
		return nil, status.Errorf(codes.Internal, "blockhash expiry height overflows at slot %d", view.Slot)
	}
	var bhBuf [44]byte
	rawBH := [32]byte(view.Blockhash)
	bhLen := encodeBase58_32(&bhBuf, &rawBH)
	return &geyserpb.GetLatestBlockhashResponse{
		Slot:                 view.Slot,
		Blockhash:            string(bhBuf[:bhLen]),
		LastValidBlockHeight: view.BlockHeight + maxProcessingAge,
	}, nil
}

func (s *Server) IsBlockhashValid(ctx context.Context, req *geyserpb.IsBlockhashValidRequest) (*geyserpb.IsBlockhashValidResponse, error) {
	if req == nil || req.Blockhash == "" {
		return nil, status.Error(codes.InvalidArgument, "blockhash is required")
	}
	blockhash, err := parseHashBase58(req.Blockhash)
	if err != nil {
		return nil, err
	}
	if s.bankViews == nil {
		return nil, status.Error(codes.Unavailable, "bank views unavailable")
	}
	level, err := parseCommitmentProto(req.Commitment)
	if err != nil {
		return nil, err
	}
	var resp *geyserpb.IsBlockhashValidResponse
	err = s.bankViews.Do(ctx, level, 0, func(r *bankview.Read) error {
		valid, berr := blockhashValidInRead(r, blockhash)
		if berr != nil {
			return berr
		}
		resp = &geyserpb.IsBlockhashValidResponse{
			Slot:  r.View.Slot,
			Valid: valid,
		}
		return nil
	})
	if err != nil {
		if ctxErr := status.FromContextError(err); ctxErr.Code() != codes.Unknown {
			return nil, ctxErr.Err()
		}
		return nil, status.Error(codes.Unavailable, "blockhash check unavailable")
	}
	return resp, nil
}

func blockhashValidInRead(r *bankview.Read, blockhash solana.Hash) (bool, error) {
	if r.View.Blockhash == blockhash {
		return true, nil
	}
	acct, err := r.Account(sealevel.SysvarRecentBlockHashesAddr)
	if err != nil {
		return false, err
	}
	if acct == nil {
		return false, accounts.ErrAccountNotFound
	}
	var recent sealevel.SysvarRecentBlockhashes
	if err := recent.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)); err != nil {
		return false, err
	}
	for _, entry := range recent {
		if solana.Hash(entry.Blockhash) == blockhash {
			return true, nil
		}
	}
	return false, nil
}

func buildVersionJSON(cfg feed.Config, ver string) string {
	payload := struct {
		Version struct {
			SolanaCore string `json:"solana-core"`
			Mithril    string `json:"mithril"`
		} `json:"version"`
		Feed struct {
			StreamIntraSlot      string `json:"stream_intra_slot"`
			HistoryResume        string `json:"history_resume"`
			FullTxMetadata       string `json:"full_tx_metadata"`
			AllowAllAccounts     string `json:"allow_all_accounts"`
			AllowAllTransactions string `json:"allow_all_transactions"`
		} `json:"feed"`
	}{}
	payload.Version.SolanaCore = version.Semver()
	payload.Version.Mithril = ver
	payload.Feed.StreamIntraSlot = strconv.FormatBool(cfg.StreamIntraSlot)
	payload.Feed.HistoryResume = strconv.FormatBool(cfg.HistoryResume)
	payload.Feed.FullTxMetadata = strconv.FormatBool(cfg.FullTxMetadata)
	payload.Feed.AllowAllAccounts = strconv.FormatBool(cfg.AllowAllAccounts)
	payload.Feed.AllowAllTransactions = strconv.FormatBool(cfg.AllowAllTransactions)
	raw, _ := json.Marshal(payload)
	return string(raw)
}

func (s *Server) GetVersion(_ context.Context, _ *geyserpb.GetVersionRequest) (*geyserpb.GetVersionResponse, error) {
	return &geyserpb.GetVersionResponse{Version: s.versionJSON}, nil
}

func unaryPanicRecoveryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			method := ""
			if info != nil {
				method = info.FullMethod
			}
			mlog.Log.Errorf("feed gRPC unary panic in %s: %v\n%s", method, r, debug.Stack())
			resp = nil
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}

func streamPanicRecoveryInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			method := ""
			if info != nil {
				method = info.FullMethod
			}
			mlog.Log.Errorf("feed gRPC stream panic in %s: %v\n%s", method, r, debug.Stack())
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(srv, ss)
}
