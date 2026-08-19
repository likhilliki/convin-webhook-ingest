package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/convin/webhook-ingest/internal/config"
	"github.com/convin/webhook-ingest/internal/httpapi"
	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/redisclient"
	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
	"github.com/redis/go-redis/v9"
)

const shutdownTimeout = 10 * time.Second
const dependencyStartupTimeout = 60 * time.Second
const dependencyRetryInterval = time.Second

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()
	ctx := context.Background()

	startupCtx, cancelStartup := context.WithTimeout(ctx, dependencyStartupTimeout)
	defer cancelStartup()

	st, err := connectStoreWithRetry(startupCtx, cfg.PostgresDSN, cfg.DBMaxConns)
	if err != nil {
		log.Error("connect postgres", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	rdb, err := connectRedisWithRetry(startupCtx, cfg.RedisAddr)
	if err != nil {
		log.Error("connect redis", "err", err)
		os.Exit(1)
	}
	defer func() { _ = rdb.Close() }()

	svc := ingest.New(st, stats.NewCache(), rdb, log)
	if err := svc.Start(ctx); err != nil {
		log.Error("start ingestion service", "err", err)
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := svc.Shutdown(shutdownCtx); err != nil {
			log.Error("drain recording work", "err", err)
		}
	}()
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: httpapi.NewRouter(svc, log)}

	go func() {
		log.Info("listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server stopped", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown", "err", err)
	}
}

func connectStoreWithRetry(ctx context.Context, dsn string, maxConns int32) (*store.Store, error) {
	var lastErr error
	for {
		st, err := store.New(ctx, dsn, maxConns)
		if err == nil {
			return st, nil
		}
		lastErr = err
		if err := waitForDependency(ctx); err != nil {
			return nil, lastErr
		}
	}
}

func connectRedisWithRetry(ctx context.Context, addr string) (*redis.Client, error) {
	var lastErr error
	for {
		rdb, err := redisclient.New(ctx, addr)
		if err == nil {
			return rdb, nil
		}
		lastErr = err
		if err := waitForDependency(ctx); err != nil {
			return nil, lastErr
		}
	}
}

func waitForDependency(ctx context.Context) error {
	timer := time.NewTimer(dependencyRetryInterval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
