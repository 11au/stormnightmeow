package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	constants "money-module/internal/config"

	"github.com/jackc/pgx/v5/pgxpool"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// resolveAndDialTigerBeetle resolves host:port to IPv4 and verifies TCP reachability.
func resolveAndDialTigerBeetle(ctx context.Context, tbAddress string) (string, error) {
	if !strings.Contains(tbAddress, ":") {
		return tbAddress, nil
	}
	host, port, err := net.SplitHostPort(tbAddress)
	if err != nil {
		return "", err
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
	if err != nil {
		return "", err
	}
	if len(ips) == 0 {
		return "", fmt.Errorf("no IPv4 address for TigerBeetle host %q", host)
	}
	resolved := net.JoinHostPort(ips[0].String(), port)
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp4", resolved)
	if err != nil {
		return "", err
	}
	_ = conn.Close()
	return resolved, nil
}

func init_tb(ctx context.Context) (tb.Client, error) {
	tbAddress := os.Getenv("TIGERBEETLE_ADDRESS")
	if len(tbAddress) == 0 {
		tbAddress = os.Getenv("TB_ADDRESS")
	}
	if len(tbAddress) == 0 {
		tbAddress = "3000"
	} else if strings.Contains(tbAddress, ":") {
		// TigerBeetle's C client requires a raw IP:port, not a DNS hostname.
		resolved, err := resolveAndDialTigerBeetle(ctx, tbAddress)
		if err != nil {
			log.Printf("Error resolving TigerBeetle address %q: %v", tbAddress, err)
			return nil, err
		}
		tbAddress = resolved
	}
	client, err := tb.NewClient(tb.ToUint128(0),
		[]string{tbAddress})
	if err != nil {
		log.Printf("Error creating client: %s", err)
		return nil, err
	}

	// boot-strap system accounts
	systemAccounts := []tb.Account{
		{
			ID:     constants.GetRealLedgerLiquidityBookId(),
			Ledger: constants.RealAccountLedger,
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetRealLedgerWorldBookId(),
			Ledger: constants.RealAccountLedger,
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetVirtualLedgerLiquidityBookId(),
			Ledger: constants.VirtualAccountLedger,
			Code:   constants.VirtualAccountCode,
		},
	}
	type createRes struct {
		results []tb.CreateAccountResult
		err     error
	}
	done := make(chan createRes, 1)
	go func() {
		results, err := client.CreateAccounts(systemAccounts)
		done <- createRes{results: results, err: err}
	}()

	var results []tb.CreateAccountResult
	select {
	case r := <-done:
		if r.err != nil {
			log.Printf("Error creating accounts: %v", r.err)
			client.Close()
			return nil, r.err
		}
		results = r.results
	case <-ctx.Done():
		// client.Close() unblocks the in-flight CreateAccounts call.
		client.Close()
		<-done
		return nil, ctx.Err()
	}

	for _, result := range results {
		// If the account already exists or it has been created we are fine
		if result.Status != tb.AccountExists && result.Status != tb.AccountCreated {
			client.Close()
			return nil, fmt.Errorf(
				"issue with world account creating accounts: %v",
				result.Status.String(),
			)
		}
	}
	return client, nil
}

func retryStartup(
	ctx context.Context,
	label string,
	timeout time.Duration,
	fn func(context.Context) error,
) error {
	startupCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoff := 250 * time.Millisecond
	for {
		if err := startupCtx.Err(); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}

		attemptCtx, attemptCancel := context.WithTimeout(startupCtx, 5*time.Second)
		err := fn(attemptCtx)
		attemptCancel()
		if err == nil {
			return nil
		}
		if startupCtx.Err() != nil {
			return fmt.Errorf("%s: %w", label, err)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-startupCtx.Done():
			timer.Stop()
			return fmt.Errorf("%s: %w (last error: %w)", label, startupCtx.Err(), err)
		}
		if backoff < 2*time.Second {
			backoff *= 2
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		}
	}
}

func openPostgresPool(ctx context.Context, dbURL string) (*pgxpool.Pool, error) {
	maxConns := int32(16)
	if raw := strings.TrimSpace(os.Getenv("MM_PG_MAX_CONNS")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("Invalid MM_PG_MAX_CONNS: %q", raw)
		}
		maxConns = int32(n)
	}
	minConns := int32(2)
	if minConns > maxConns {
		minConns = maxConns
	}

	pgConfig, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("Failed to parse Postgres config: %w", err)
	}
	pgConfig.MaxConns = maxConns
	pgConfig.MinConns = minConns
	pgConfig.MaxConnIdleTime = 5 * time.Minute

	var dbPool *pgxpool.Pool
	if err := retryStartup(ctx, "postgres", 25*time.Second, func(attemptCtx context.Context) error {
		pool, err := pgxpool.NewWithConfig(attemptCtx, pgConfig)
		if err != nil {
			return err
		}
		if err = pool.Ping(attemptCtx); err != nil {
			pool.Close()
			return err
		}
		dbPool = pool
		return nil
	}); err != nil {
		return nil, fmt.Errorf("Failed to connect to Postgres: %w", err)
	}
	return dbPool, nil
}

func boolEnv(name string) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return false, nil
	}
	return strconv.ParseBool(raw)
}
