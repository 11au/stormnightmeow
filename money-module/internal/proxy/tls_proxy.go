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
	"time"
)

const (
	dialTimeout     = 10 * time.Second
	keepAlivePeriod = 30 * time.Second
)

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
	return ServeWithConfig(ctx, listenAddr, upstreamAddr, tlsCfg, logger)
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
			logger.Warn("accept failed", "err", err)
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

	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: keepAlivePeriod,
		},
		Config: tlsCfg,
	}
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	upstreamConn, err := dialer.DialContext(dialCtx, "tcp", upstreamAddr)
	cancel()
	if err != nil {
		logger.Warn("upstream TLS dial failed", "upstream", upstreamAddr, "err", err)
		return
	}
	defer upstreamConn.Close()
	if tc, ok := upstreamConn.(*tls.Conn); ok {
		tuneTCP(tc.NetConn())
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		_, _ = io.Copy(upstreamConn, clientConn)
		closeWrite(upstreamConn)
	}()

	go func() {
		defer wg.Done()
		_, _ = io.Copy(clientConn, upstreamConn)
		closeWrite(clientConn)
	}()

	wg.Wait()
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
