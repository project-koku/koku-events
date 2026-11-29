package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/osac-project/cost-event-consumer/internal/api"
	"github.com/osac-project/cost-event-consumer/internal/authn"
	"github.com/osac-project/cost-event-consumer/internal/config"
	"github.com/osac-project/cost-event-consumer/internal/custommetrics"
	"github.com/osac-project/cost-event-consumer/internal/inventory"
	"github.com/osac-project/cost-event-consumer/internal/kafka"
	"github.com/osac-project/cost-event-consumer/internal/metering"
	"github.com/osac-project/cost-event-consumer/internal/metrics"
	"github.com/osac-project/cost-event-consumer/internal/osac"
	"github.com/osac-project/cost-event-consumer/internal/rating"
	"github.com/osac-project/cost-event-consumer/internal/reconciler"
	"github.com/osac-project/cost-event-consumer/internal/ruleengine"
	"github.com/osac-project/cost-event-consumer/internal/splunk"
	"github.com/osac-project/cost-event-consumer/internal/watcher"
	defaultRules "github.com/osac-project/cost-event-consumer/rules"
)

func main() {
	cfg := config.Load()

	logLevel := parseLogLevel(cfg.LogLevel)
	var logHandler slog.Handler
	opts := &slog.HandlerOptions{Level: logLevel}
	if cfg.LogFormat == "json" {
		logHandler = slog.NewJSONHandler(os.Stderr, opts)
	} else {
		logHandler = slog.NewTextHandler(os.Stderr, opts)
	}
	logger := slog.New(logHandler)

	if err := cfg.Validate(); err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := pgxpool.New(ctx, cfg.InventoryDBURL)
	if err != nil {
		logger.Error("failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("database not reachable", "error", err)
		os.Exit(1)
	}
	logger.Info("connected to inventory database")

	store := inventory.NewStore(pool, logger)
	if err := store.RunMigrations(ctx); err != nil {
		logger.Error("failed to run migrations", "error", err)
		os.Exit(1)
	}
	logger.Info("database schema ready")

	if err := rating.SeedDefaultRates(ctx, store, logger); err != nil {
		logger.Error("failed to seed default rates", "error", err)
		os.Exit(1)
	}

	if err := rating.SeedDefaultQuotas(ctx, store, logger); err != nil {
		logger.Error("failed to seed default quotas", "error", err)
		os.Exit(1)
	}
	if err := seedDefaultPricingRules(ctx, store, logger); err != nil {
		logger.Error("failed to seed default pricing rules", "error", err)
		os.Exit(1)
	}

	m := metering.New(store, cfg.MeteringInterval, logger)
	rt := rating.New(store, cfg.RatingInterval, cfg.RatingBatchSize, logger)

	re := ruleengine.NewFromStore(store)
	rt.SetRuleEngine(re)
	logger.Info("rule engine enabled", "source", "database")

	var w *watcher.Watcher
	var r *reconciler.Reconciler

	osacNeeded := !cfg.ComponentDisabled("watcher") || !cfg.ComponentDisabled("reconciler")
	if osacNeeded {
		osacClient, err := osac.NewClient(cfg.OSACBaseURL, cfg.OSACToken, cfg.OSACCACert, logger)
		if err != nil {
			logger.Error("failed to create OSAC client", "error", err)
			os.Exit(1)
		}
		if cfg.OSACGRPCAddress != "" {
			osacClient.SetGRPCAddress(cfg.OSACGRPCAddress)
		}
		w = watcher.New(osacClient, store, m, logger)
		r = reconciler.New(osacClient, store, w, cfg.ReconcileInterval, logger)
		r.SetEntities(cfg.ReconcileEntities)
	}

	logger.Info("starting cost-event-consumer",
		"osac_url", cfg.OSACBaseURL,
		"reconcile_interval", cfg.ReconcileInterval,
		"reconcile_entities", cfg.ReconcileEntities,
		"metering_interval", cfg.MeteringInterval,
		"rating_interval", cfg.RatingInterval,
		"ingest_addr", cfg.IngestListenAddr,
		"disabled_components", cfg.DisabledComponents,
	)

	g, ctx := errgroup.WithContext(ctx)

	startComponent := func(name string, fn func() error) {
		if cfg.ComponentDisabled(name) {
			logger.Info("component disabled, skipping", "component", name)
			return
		}
		g.Go(safeGo(logger, name, fn))
	}

	if w != nil {
		startComponent("watcher", func() error { return w.Run(ctx) })
	}
	if r != nil {
		startComponent("reconciler", func() error { return r.Run(ctx) })
	}
	startComponent("metering", func() error { return m.Run(ctx) })
	startComponent("rating", func() error { return rt.Run(ctx) })

	if cfg.SplunkHECURL != "" {
		sf := splunk.New(store, cfg.SplunkHECURL, cfg.SplunkHECToken,
			cfg.SplunkIndex, cfg.SplunkInterval, cfg.SplunkTLSInsecure, logger)
		startComponent("splunk", func() error { return sf.Run(ctx) })
		logger.Info("splunk forwarder enabled", "url", cfg.SplunkHECURL, "interval", cfg.SplunkInterval)
	}

	var kafkaProducer *kafka.Producer
	var kafkaCfg kafka.Config
	kafkaEnabled := cfg.KafkaBrokers != ""
	if kafkaEnabled {
		kafkaMode := cfg.KafkaMode
		kafkaCfg = kafka.Config{
			Brokers:          strings.Split(cfg.KafkaBrokers, ","),
			ConsumerGroup:    cfg.KafkaConsumerGroup,
			TopicPrefix:      cfg.KafkaTopicPrefix,
			ProducerEnabled:  kafkaMode == "both" || kafkaMode == "producer",
			ConsumerEnabled:  kafkaMode == "both" || kafkaMode == "consumer",
			ReaderMode:       cfg.KafkaReaderMode,
			HeartbeatPrefix:  cfg.KafkaHeartbeatPrefix,
			IncludeInference: cfg.KafkaIncludeInference,
			TLSEnabled:       cfg.KafkaTLSEnabled,
			TLSCACert:        cfg.KafkaTLSCACert,
			SASLUsername:     cfg.KafkaSASLUsername,
			SASLPasswordFile: cfg.KafkaSASLPasswordFile,
			SASLPassword:     cfg.KafkaSASLPassword,
		}
		logger.Info("kafka configured",
			"brokers", cfg.KafkaBrokers,
			"mode", kafkaMode,
			"reader_mode", kafkaCfg.NormalizedReaderMode(),
			"tls", kafkaCfg.TLSEnabled,
			"sasl", kafkaCfg.SASLUsername != "",
		)

		if kafkaCfg.ProducerEnabled {
			var err error
			kafkaProducer, err = kafka.NewProducer(kafkaCfg, logger)
			if err != nil {
				logger.Error("failed to create Kafka producer", "error", err)
			} else {
				defer kafkaProducer.Close()
				// Kafka is an optional producer for the retained OSAC watcher path.
				// HTTP and batch ingestion process directly and never publish here.
				if w != nil {
					w.SetKafkaPublisher(kafkaProducer)
				}
				logger.Info("kafka producer enabled")
			}
		}
	}

	// Metrics server on a separate port (no auth).
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.Handler())
	metricsSrv := &http.Server{Addr: ":" + cfg.MetricsPort, Handler: metricsMux, ReadHeaderTimeout: 10 * time.Second}
	g.Go(func() error {
		logger.Info("metrics endpoint listening", "addr", ":"+cfg.MetricsPort)
		if err := metricsSrv.ListenAndServe(); err != http.ErrServerClosed {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return metricsSrv.Shutdown(shutdownCtx)
	})

	var cmRegistry *custommetrics.Registry
	if cfg.CustomMetricsConfigPath != "" {
		var cmErr error
		cmRegistry, cmErr = custommetrics.LoadFromFile(cfg.CustomMetricsConfigPath, logger)
		if cmErr != nil {
			logger.Error("failed to load custom metrics config", "path", cfg.CustomMetricsConfigPath, "error", cmErr)
			os.Exit(1)
		}
	}

	h := api.NewAPIHandler(store, m, cfg, cmRegistry, logger)
	if r != nil {
		h.SetReconciler(r)
	}

	// Start Kafka consumer if configured (uses handler as event processor).
	if kafkaEnabled && kafkaCfg.ConsumerEnabled {
		kc, err := kafka.NewConsumer(kafkaCfg, h, logger, kafka.WithDeadLetterWriter(store))
		if err != nil {
			logger.Error("failed to create Kafka consumer", "error", err)
			if kafkaCfg.NormalizedReaderMode() == kafka.ReaderModeOSACReader {
				os.Exit(1)
			}
		} else {
			startComponent("kafka-consumer", func() error {
				defer kc.Close()
				return kc.Run(ctx)
			})
			logger.Info("kafka consumer enabled",
				"group", cfg.KafkaConsumerGroup,
				"reader_mode", kafkaCfg.NormalizedReaderMode(),
			)
		}
	}

	if cfg.IngestListenAddr != "" {

		auth, err := authn.New(cfg.AuthIssuerURL, cfg.OSACCACert, cfg.AuthTrustIdentityHeader, logger)
		if err != nil {
			logger.Error("failed to create auth middleware", "error", err)
			os.Exit(1)
		}
		auth.SetExportSharedSecret(cfg.ExportSharedSecret)

		mux := http.NewServeMux()
		api.HandlerFromMux(h, mux)
		h.RegisterLegacyRoutes(mux)
		if cfg.DebugDashboard {
			h.RegisterDebugRoutes(mux)
		}

		srv := &http.Server{
			Addr:           cfg.IngestListenAddr,
			Handler:        metrics.RequestLogger(logger, metrics.HTTPMiddleware(panicRecovery(logger, auth.Wrap(mux)))),
			ReadTimeout:    10 * time.Second,
			WriteTimeout:   180 * time.Second,
			MaxHeaderBytes: 1 << 20,
		}
		g.Go(func() error {
			logger.Info("ingest endpoint listening", "addr", cfg.IngestListenAddr)
			if err := srv.ListenAndServe(); err != http.ErrServerClosed {
				return err
			}
			return nil
		})
		g.Go(func() error {
			<-ctx.Done()
			logger.Info("shutting down ingest server, draining in-flight requests")
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer shutdownCancel()
			return srv.Shutdown(shutdownCtx)
		})
	}

	if err := g.Wait(); err != nil {
		logger.Error("consumer exited with error", "error", err)
		os.Exit(1)
	}

	logger.Info("cost-event-consumer stopped")
}

func seedDefaultPricingRules(ctx context.Context, store *inventory.Store, logger *slog.Logger) error {
	existing, err := store.AllPricingRules(ctx)
	if err != nil {
		return fmt.Errorf("load existing pricing rules: %w", err)
	}

	existingNames := make(map[string]struct{}, len(existing))
	for _, rule := range existing {
		existingNames[rule.Name] = struct{}{}
	}

	entries, err := defaultRules.FS.ReadDir(".")
	if err != nil {
		return fmt.Errorf("read embedded pricing rules: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if _, ok := existingNames[entry.Name()]; ok {
			continue
		}

		data, err := defaultRules.FS.ReadFile(entry.Name())
		if err != nil {
			return fmt.Errorf("read embedded pricing rule %q: %w", entry.Name(), err)
		}
		if err := store.UpsertPricingRule(ctx, entry.Name(), data); err != nil {
			return fmt.Errorf("seed pricing rule %q: %w", entry.Name(), err)
		}
		logger.Info("seeded default pricing rule", "name", entry.Name())
	}

	return nil
}

func safeGo(logger *slog.Logger, name string, fn func() error) func() error {
	return func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("goroutine panic", "component", name,
					"error", r, "stack", string(debug.Stack()))
				err = fmt.Errorf("goroutine %s panicked: %v", name, r)
			}
		}()
		return fn()
	}
}

func panicRecovery(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				logger.Error("http handler panic", "error", err,
					"method", r.Method, "path", r.URL.Path,
					"stack", string(debug.Stack()))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte(`{"error":"internal server error"}`))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func parseLogLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
