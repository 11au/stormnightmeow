package proxy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"money-module/internal/requestctx"
	pb "warchest/protos/mm_pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	dialTimeout     = 10 * time.Second
	probeTimeout    = 8 * time.Second
	keepAlivePeriod = 30 * time.Second
)

var nextConnID atomic.Uint64

// ServeTLS accepts plain TCP connections on listenAddr and tunnels each
// connection over TLS to upstreamAddr (host:port) until ctx is canceled.
func ServeTLS(ctx context.Context, listenAddr, upstreamAddr string, logger *slog.Logger) error {
	host, _, err := net.SplitHostPort(upstreamAddr)
	if err != nil {
		return fmt.Errorf("invalid upstream address %q: %w", upstreamAddr, err)
	}
	tlsCfg := &tls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	}
	go ProbeUpstream(ctx, listenAddr, upstreamAddr, tlsCfg.Clone(), logger)
	return ServeWithConfig(ctx, listenAddr, upstreamAddr, tlsCfg, logger)
}

// ProbeUpstream runs a non-fatal diagnostic check against upstreamAddr:
// DNS lookup, TLS handshake, and a read-only ReadSociety gRPC call sent
// through the local proxy listener with x-actor-id=vm-startup-probe (which
// exercises the exact grader -> proxy -> TLS -> laptop gRPC path and logs
// on both sides).
func ProbeUpstream(ctx context.Context, listenAddr, upstreamAddr string, tlsCfg *tls.Config, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	host, _, err := net.SplitHostPort(upstreamAddr)
	if err != nil {
		logger.Warn("upstream probe: invalid address", "upstream", upstreamAddr, "err", err)
		return
	}

	dnsStart := time.Now()
	ips, err := net.DefaultResolver.LookupHost(probeCtx, host)
	if err != nil {
		logger.Warn("upstream probe: dns lookup failed",
			"host", host,
			"duration_ms", time.Since(dnsStart).Milliseconds(),
			"err", err,
		)
		return
	}
	logger.Info("upstream probe: dns resolved",
		"host", host,
		"ip_count", len(ips),
		"first_ip", ips[0],
		"duration_ms", time.Since(dnsStart).Milliseconds(),
	)

	tlsStart := time.Now()
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: probeTimeout},
		Config:    tlsCfg,
	}
	rawConn, err := dialer.DialContext(probeCtx, "tcp", upstreamAddr)
	if err != nil {
		logger.Warn("upstream probe: tls dial failed",
			"upstream", upstreamAddr,
			"duration_ms", time.Since(tlsStart).Milliseconds(),
			"err", err,
		)
		return
	}
	state := rawConn.(*tls.Conn).ConnectionState()
	remote := rawConn.RemoteAddr().String()
	_ = rawConn.Close()
	certCN := ""
	if len(state.PeerCertificates) > 0 {
		certCN = state.PeerCertificates[0].Subject.CommonName
	}
	logger.Info("upstream probe: tls handshake ok",
		"upstream", upstreamAddr,
		"remote", remote,
		"tls_version", tls.VersionName(state.Version),
		"cert_cn", certCN,
		"duration_ms", time.Since(tlsStart).Milliseconds(),
	)

	_, listenPort, err := net.SplitHostPort(listenAddr)
	if err != nil || listenPort == "" {
		return
	}
	localTarget := net.JoinHostPort("127.0.0.1", listenPort)

	grpcStart := time.Now()
	grpcConn, err := grpc.NewClient(
		localTarget,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		logger.Warn("upstream probe: grpc client init failed", "target", localTarget, "err", err)
		return
	}
	defer grpcConn.Close()

	callCtx := metadata.AppendToOutgoingContext(probeCtx, requestctx.ActorHeader, "vm-startup-probe")
	_, err = pb.NewMoneyModuleClient(grpcConn).ReadSociety(callCtx, &pb.ReadSocietyRequest{
		Id: &pb.UUID{Value: make([]byte, 16)},
	})
	code := status.Code(err)
	if code == codes.OK || code == codes.NotFound || code == codes.InvalidArgument || code == codes.PermissionDenied {
		logger.Info("upstream probe: grpc roundtrip ok",
			"upstream", upstreamAddr,
			"grpc_code", code.String(),
			"duration_ms", time.Since(grpcStart).Milliseconds(),
		)
		return
	}
	logger.Warn("upstream probe: grpc roundtrip failed",
		"upstream", upstreamAddr,
		"grpc_code", code.String(),
		"duration_ms", time.Since(grpcStart).Milliseconds(),
		"err", err,
	)
}

// ServeWithConfig listens on listenAddr and proxies each accepted TCP
// connection to upstreamAddr using tlsCfg.
func ServeWithConfig(
	ctx context.Context,
	listenAddr, upstreamAddr string,
	tlsCfg *tls.Config,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.Default()
	}
	lc := net.ListenConfig{KeepAlive: keepAlivePeriod}
	lis, err := lc.Listen(ctx, "tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	return ServeListener(ctx, lis, upstreamAddr, tlsCfg, logger)
}

// ServeListener accepts connections from lis and forwards each over TLS to
// upstreamAddr until ctx is canceled or lis fails permanently.
func ServeListener(
	ctx context.Context,
	lis net.Listener,
	upstreamAddr string,
	tlsCfg *tls.Config,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.Default()
	}
	defer lis.Close()

	go func() {
		<-ctx.Done()
		_ = lis.Close()
	}()

	logger.Info("MoneyModule TLS proxy listening",
		"listen", lis.Addr().String(),
		"upstream", upstreamAddr,
	)

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		clientConn, err := lis.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			logger.Warn("proxy accept failed", "err", err)
			continue
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			handleConn(ctx, c, upstreamAddr, tlsCfg, logger)
		}(clientConn)
	}
}

func handleConn(
	ctx context.Context,
	clientConn net.Conn,
	upstreamAddr string,
	tlsCfg *tls.Config,
	logger *slog.Logger,
) {
	defer clientConn.Close()
	tuneTCP(clientConn)

	connID := nextConnID.Add(1)
	start := time.Now()
	clientAddr := clientConn.RemoteAddr().String()
	logger.Info("proxy connection accepted", "conn_id", connID, "client", clientAddr)

	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: keepAlivePeriod,
		},
		Config: tlsCfg,
	}
	dialStart := time.Now()
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	upstreamConn, err := dialer.DialContext(dialCtx, "tcp", upstreamAddr)
	cancel()
	if err != nil {
		logger.Warn("proxy upstream dial failed",
			"conn_id", connID,
			"client", clientAddr,
			"upstream", upstreamAddr,
			"dial_ms", time.Since(dialStart).Milliseconds(),
			"err", err,
		)
		return
	}
	defer upstreamConn.Close()
	if tc, ok := upstreamConn.(*tls.Conn); ok {
		tuneTCP(tc.NetConn())
	}
	logger.Info("proxy upstream connected",
		"conn_id", connID,
		"client", clientAddr,
		"upstream_remote", upstreamConn.RemoteAddr().String(),
		"dial_ms", time.Since(dialStart).Milliseconds(),
	)

	var (
		wg       sync.WaitGroup
		toUp     int64
		toClient int64
		errUp    error
		errDown  error
	)
	wg.Add(2)

	go func() {
		defer wg.Done()
		toUp, errUp = io.Copy(upstreamConn, clientConn)
		closeWrite(upstreamConn)
	}()

	go func() {
		defer wg.Done()
		toClient, errDown = io.Copy(clientConn, upstreamConn)
		closeWrite(clientConn)
	}()

	wg.Wait()

	attrs := []any{
		"conn_id", connID,
		"client", clientAddr,
		"bytes_to_upstream", toUp,
		"bytes_to_client", toClient,
		"duration_ms", time.Since(start).Milliseconds(),
	}
	if errUp != nil && !errors.Is(errUp, net.ErrClosed) {
		attrs = append(attrs, "err_to_upstream", errUp)
	}
	if errDown != nil && !errors.Is(errDown, net.ErrClosed) {
		attrs = append(attrs, "err_to_client", errDown)
	}
	logger.Info("proxy connection closed", attrs...)
}

func tuneTCP(c net.Conn) {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tc.SetNoDelay(true)
	_ = tc.SetKeepAlive(true)
	_ = tc.SetKeepAlivePeriod(keepAlivePeriod)
}

type writeCloser interface {
	CloseWrite() error
}

func closeWrite(c net.Conn) {
	if wc, ok := c.(writeCloser); ok {
		_ = wc.CloseWrite()
	}
}
