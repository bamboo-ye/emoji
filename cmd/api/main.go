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
	"meme-generator/internal/degrade"
	"meme-generator/internal/dispatcher"
	"meme-generator/internal/httpapi"
	"meme-generator/internal/kafkax"
	"meme-generator/internal/outbox"
	"meme-generator/internal/realtime"
	"meme-generator/internal/redisx"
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

	redisClient := redisx.New(cfg)
	writer := kafkax.NewWriter(cfg.KafkaBrokers)
	defer writer.Close()
	resultReader := kafkax.NewReader(cfg.KafkaBrokers, cfg.KafkaTopicResult, "meme-result-dispatchers")
	defer resultReader.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	relay := outbox.NewRelay(db, writer)
	go relay.Run(ctx)

	degradeController := degrade.NewController(cfg, db, redisClient)
	go degradeController.Run(ctx)

	hub := realtime.NewHub(redisClient, "api-local")
	resultDispatcher := dispatcher.New(db, redisClient, resultReader, hub)
	go func() {
		if err := resultDispatcher.Run(ctx); err != nil && ctx.Err() == nil {
			log.Printf("result dispatcher stopped: %v", err)
		}
	}()

	router := httpapi.NewRouter(cfg, db, redisClient, hub)
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("api listening on %s", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen api: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}
