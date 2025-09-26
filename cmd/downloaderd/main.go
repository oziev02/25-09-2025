package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/oziev02/25-09-2025/internal/app"
	"github.com/oziev02/25-09-2025/internal/common/logging"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dataDir := flag.String("data-dir", "./var/data", "data directory")
	concurrency := flag.Int("concurrency", 6, "global concurrent downloads")
	maxFileSize := flag.Int64("max-file-size", 1<<30, "max file size bytes (default 1GiB)")
	flag.Parse()

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		panic(err)
	}

	logger := logging.New()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	appSvc, httpSrv, err := app.Bootstrap(ctx, app.Config{
		Addr:        *addr,
		DataDir:     *dataDir,
		Concurrency: *concurrency,
		MaxFileSize: *maxFileSize,
		Logger:      logger,
	})
	if err != nil {
		logger.Error("bootstrap_failed", logging.KV{"error": err.Error()})
		os.Exit(1)
	}

	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http_listen_failed", logging.KV{"error": err.Error()})
		}
	}()
	logger.Info("server_started", logging.KV{"addr": *addr})

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigc
	logger.Info("signal_received", logging.KV{"signal": sig.String()})

	shutdownCtx, cancel2 := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel2()

	if err := appSvc.BeginShutdown(shutdownCtx); err != nil {
		logger.Error("app_shutdown_begin_error", logging.KV{"error": err.Error()})
	}
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http_shutdown_error", logging.KV{"error": err.Error()})
	}
	if err := appSvc.Wait(shutdownCtx); err != nil {
		logger.Error("app_shutdown_wait_error", logging.KV{"error": err.Error()})
	}
	logger.Info("server_stopped", nil)
}
