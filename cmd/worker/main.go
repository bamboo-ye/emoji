package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"meme-generator/internal/config"
	"meme-generator/internal/database"
	"meme-generator/internal/kafkax"
	"meme-generator/internal/metrics"
	"meme-generator/internal/openrouter"
	"meme-generator/internal/worker"
)

func main() {
	cfg := config.Load()

	db, err := database.Open(cfg.MySQLDSN)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	if err := database.AutoMigrate(db); err != nil {
		log.Fatalf("migrate mysql: %v", err)
	}

	ensureCtx, ensureCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := kafkax.EnsureTopics(ensureCtx, cfg.KafkaBrokers, cfg.KafkaTopicRequest, cfg.KafkaTopicResult); err != nil {
		ensureCancel()
		log.Fatalf("ensure kafka topics: %v", err)
	}
	ensureCancel()

	generator := openrouter.NewClient(cfg)
	reader := kafkax.NewReader(cfg.KafkaBrokers, cfg.KafkaTopicRequest, cfg.KafkaWorkerGroupID)
	defer reader.Close()

	writer := kafkax.NewWriter(cfg.KafkaBrokers)
	defer writer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metricsServer := &http.Server{
		Addr:              cfg.WorkerMetricsAddr,
		Handler:           workerMetricsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("worker metrics listening on %s", cfg.WorkerMetricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("worker metrics server stopped: %v", err)
		}
	}()

	log.Printf("worker consuming topic=%s", cfg.KafkaTopicRequest)
	if err := worker.New(db, reader, writer, generator, cfg).Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("worker stopped: %v", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsServer.Shutdown(shutdownCtx)
}

func workerMetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(metrics.FormatWorkerPrometheus()))
	})
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	return mux
}
