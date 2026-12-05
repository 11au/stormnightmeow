package main

import (
	ctx "context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	handlers "money-module/internal/grpc"
	"money-module/internal/logging"
	"money-module/internal/proxy"
	"money-module/internal/repository"
	"money-module/internal/security/fieldcrypt"
	service "money-module/internal/service"

	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5/pgxpool"
	tb "github.com/tigerbeetle/tigerbeetle-go"
	"google.golang.org/grpc"
)

func init_tb() (tb.Client, error) {
	tbAddress := os.Getenv("TIGERBEETLE_ADDRESS")
	if len(tbAddress) == 0 {
		tbAddress = os.Getenv("TB_ADDRESS")
	}
	if len(tbAddress) == 0 {
		tbAddress = "3000"
	} else if strings.Contains(tbAddress, ":") {
		// TigerBeetle's C client requires a raw IP:port, not a DNS hostname.
		resolved, err := net.ResolveTCPAddr("tcp4", tbAddress)
		if err != nil {
			log.Printf("Error resolving TigerBeetle address %q: %v", tbAddress, err)
			return nil, err
		}
		tbAddress = resolved.String()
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
	results, err := client.CreateAccounts(systemAccounts)

	if err != nil {
		log.Printf("Error creating accounts: %v", err)
		return nil, err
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

func main() {
	logger := logging.New(os.Stdout, slog.LevelInfo)
	slog.SetDefault(logger) // also routes the standard "log" package through redaction

	port := os.Getenv("MM_PORT")
	if port == "" {
		port = "6767"
	}

	if upstream := strings.TrimSpace(os.Getenv("MM_UPSTREAM_TLS_ADDR")); upstream != "" {
		logger.Info("starting money_module", "mode", "tls-proxy", "port", port, "upstream", upstream)
		sigCtx, stop := signal.NotifyContext(ctx.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		if err := proxy.ServeTLS(sigCtx, ":"+port, upstream, logger); err != nil {
			log.Fatalf("Upstream TLS proxy failed: %v", err)
		}
		return
	}

	logger.Info("starting money_module", "mode", "local", "port", port)
	summaryCtx, cancelSummary := ctx.WithCancel(ctx.Background())
	defer cancelSummary()

	// RecoveryInterceptor is outermost so a panic in any handler (or in the
	// logging/metadata interceptor) becomes an INTERNAL error for that one
	// request instead of crashing the whole process.
	grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(
		handlers.RecoveryInterceptor(logger),
		handlers.TrafficSummaryInterceptor(summaryCtx, logger, 10*time.Second),
		handlers.UnaryInterceptor(logger),
	))

	initCtx, cancel := ctx.WithTimeout(ctx.Background(), 10*time.Second)
	defer cancel()

	dbURL := os.Getenv("MM_DATABASE_URL")
	if dbURL == "" {
		log.Fatal("MM_DATABASE_URL environment variable is required")
	}
	dbPool, err := pgxpool.New(initCtx, dbURL)
	if err != nil {
		log.Fatalf("Failed to initialise Postgres Pool: %v", err)
	}
	defer dbPool.Close()
	if err = dbPool.Ping(initCtx); err != nil {
		log.Fatalf("Failed to ping Postgres: %v", err)
	}

	tbClient, err := init_tb()
	if err != nil {
		log.Fatalf("Error initialising tb client: %v", err)
	}
	defer tbClient.Close()

	requireScope, err := boolEnv("MM_REQUIRE_SOCIETY_SCOPE")
	if err != nil {
		log.Fatalf("Invalid MM_REQUIRE_SOCIETY_SCOPE: %v", err)
	}

	// Bank details are only served when the encryption key is configured;
	// without it those routes return Unavailable and nothing is stored.
	var bankCipher service.FieldCipher
	if c, err := fieldcrypt.NewFromEnv(); err == nil {
		bankCipher = c
	} else if errors.Is(err, fieldcrypt.ErrKeyMissing) {
		slog.Warn("bank details disabled: encryption key not configured",
			"env", fieldcrypt.KeyEnvVar)
	} else {
		log.Fatalf("Invalid %s: %v", fieldcrypt.KeyEnvVar, err)
	}

	store := repository.NewStore(dbPool)
	// Account and society metadata are read on almost every request but only
	// written on create/archive, so they sit behind in-process write-through
	// caches. Postgres stays the source of truth. The account cache is shared
	// so bank-details authorization reads from it too. The encrypted bank_details
	// row itself is never cached: every read must be audited.
	accountStore := service.NewCachedAccountStore(db.New(dbPool), service.DefaultAccountCacheEntries)
	societies := service.NewCachedSocietyStore(store, service.DefaultSocietyCacheEntries)
	moneyModule := &service.MoneyModuleService{
		Tb:        tbClient,
		Pg:        dbPool,
		Queries:   accountStore,
		Societies: societies,
	}
	if err := moneyModule.WarmSystemAccounts(initCtx); err != nil {
		slog.Warn("system accounts not loaded; run vm/init_db.sql", "err", err)
	}

	handler := &handlers.MoneyModuleHandler{
		Svc: moneyModule,
		Societies: &service.SocietyService{
			Store:               societies,
			Tb:                  tbClient,
			RequireSocietyScope: requireScope,
		},
		BankDetails: &service.BankDetailsService{
			Store:               service.NewCachedBankStore(store, accountStore),
			Cipher:              bankCipher,
			RequireSocietyScope: requireScope,
		},
	}
	pb.RegisterMoneyModuleServer(grpcServer, handler)

	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", port, err)
	}

	log.Printf("MoneyModule gRPC server listening on :%s...", port)
	if err = grpcServer.Serve(lis); err != nil {
		log.Fatalf("gRPC server failed: %v", err)
	}
}

func boolEnv(name string) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return false, nil
	}
	return strconv.ParseBool(raw)
}
