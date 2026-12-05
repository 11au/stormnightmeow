package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	db "money-module/db/postgres/generated"
	"money-module/internal/admission"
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

func main() {
	logger := logging.New(os.Stdout, slog.LevelInfo)
	slog.SetDefault(logger) // also routes the standard "log" package through redaction

	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	port := os.Getenv("MM_PORT")
	if port == "" {
		port = "6767"
	}

	if upstream := strings.TrimSpace(os.Getenv("MM_UPSTREAM_TLS_ADDR")); upstream != "" {
		logger.Info("starting money_module", "mode", "tls-proxy", "port", port, "upstream", upstream)
		if err := proxy.ServeTLS(runCtx, ":"+port, upstream, logger); err != nil {
			log.Fatalf("Upstream TLS proxy failed: %v", err)
		}
		return
	}

	logger.Info("starting money_module", "mode", "local", "port", port)

	dbURL := os.Getenv("MM_DATABASE_URL")
	if dbURL == "" {
		log.Fatal("MM_DATABASE_URL environment variable is required")
	}

	dbPool, err := openPostgresPool(runCtx, dbURL)
	if err != nil {
		log.Fatal(err)
	}

	var tbClient tb.Client
	if err := retryStartup(runCtx, "tigerbeetle", 25*time.Second, func(attemptCtx context.Context) error {
		client, err := init_tb(attemptCtx)
		if err != nil {
			return err
		}
		tbClient = client
		return nil
	}); err != nil {
		log.Fatalf("Error initialising tb client: %v", err)
	}
	// Closed by stopServerWithTimeout within the shutdown budget, not by a
	// defer: pgxpool.Close blocks on connections held by stuck handlers.
	cleanup := func() {
		tbClient.Close()
		dbPool.Close()
	}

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

	handler := buildHandler(runCtx, dbPool, tbClient, requireScope, bankCipher)
	serverOpts := append(
		handlers.DefaultServerOptions(logger),
		grpc.ChainUnaryInterceptor(handlers.TrafficSummaryInterceptor(runCtx, logger, 10*time.Second)),
	)
	grpcServer := grpc.NewServer(serverOpts...)
	pb.RegisterMoneyModuleServer(grpcServer, handler)

	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", port, err)
	}

	log.Printf("MoneyModule gRPC server listening on :%s...", port)
	if _, err := serveUntilShutdown(runCtx, grpcServer, lis, cleanup); err != nil {
		log.Fatalf("gRPC server failed: %v", err)
	}
}

func buildHandler(
	ctx context.Context,
	dbPool *pgxpool.Pool,
	tbClient tb.Client,
	requireScope bool,
	bankCipher service.FieldCipher,
) *handlers.MoneyModuleHandler {
	store := repository.NewStore(dbPool)
	// Account and society metadata are read on almost every request but only
	// written on create/archive, so they sit behind in-process write-through
	// caches. Postgres stays the source of truth. The account cache is shared
	// so bank-details authorization reads from it too. The encrypted bank_details
	// row itself is never cached: every read must be audited.
	societies := service.NewCachedSocietyStore(store, service.DefaultSocietyCacheEntries)
	societyIndex, _ := societies.(service.SocietyAccountIndex)
	accountStore := service.NewCachedAccountStoreWithSocietyIndex(
		db.New(dbPool),
		service.DefaultAccountCacheEntries,
		societyIndex,
	)
	moneyModule := &service.MoneyModuleService{
		Tb:        tbClient,
		Pg:        dbPool,
		Queries:   accountStore,
		Societies: societies,
	}
	warmCtx, warmCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := moneyModule.WarmSystemAccounts(warmCtx); err != nil {
		slog.Warn("system accounts not loaded; run vm/init_db.sql", "err", err)
	}
	warmCancel()

	return &handlers.MoneyModuleHandler{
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
		TransferReadQueue: admission.New(
			handlers.DefaultTransferReadMaxActive,
			handlers.DefaultTransferReadMaxQueued,
			handlers.DefaultReadQueueWait,
		),
		SocietyReadQueue: admission.New(
			handlers.DefaultSocietyReadMaxActive,
			handlers.DefaultSocietyReadMaxQueued,
			handlers.DefaultReadQueueWait,
		),
	}
}
