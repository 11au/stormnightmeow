package proxy

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"
)

func selfSignedTLSConfigs(t *testing.T) (serverCfg, clientCfg *tls.Config) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)

	serverCfg = &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{der},
			PrivateKey:  priv,
		}},
		MinVersion: tls.VersionTLS12,
	}
	clientCfg = &tls.Config{
		RootCAs:    pool,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS12,
	}
	return serverCfg, clientCfg
}

func TestServeListenerProxiesBidirectionalTLS(t *testing.T) {
	serverCfg, clientCfg := selfSignedTLSConfigs(t)

	upstreamLis, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer upstreamLis.Close()

	go func() {
		for {
			conn, err := upstreamLis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()

	proxyLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeListener(ctx, proxyLis, upstreamLis.Addr().String(), clientCfg, slog.New(slog.DiscardHandler))
	}()

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", proxyLis.Addr().String(), 5*time.Second)
			if err != nil {
				t.Errorf("worker %d dial: %v", id, err)
				return
			}
			defer conn.Close()

			payload := fmt.Appendf(nil, "stormnight-grpc-payload-%d", id)
			if _, err := conn.Write(payload); err != nil {
				t.Errorf("worker %d write: %v", id, err)
				return
			}
			_ = conn.(*net.TCPConn).CloseWrite()

			got, err := io.ReadAll(conn)
			if err != nil {
				t.Errorf("worker %d read: %v", id, err)
				return
			}
			if !bytes.Equal(got, payload) {
				t.Errorf("worker %d mismatch: got %q want %q", id, got, payload)
			}
		}(i)
	}
	wg.Wait()

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("ServeListener returned error: %v", err)
	}
}
