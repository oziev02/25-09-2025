package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/oziev02/25-09-2025/internal/adapter/downloader"
	httpadapter "github.com/oziev02/25-09-2025/internal/adapter/http"
	"github.com/oziev02/25-09-2025/internal/adapter/storage"
	"github.com/oziev02/25-09-2025/internal/common/logging"
	"github.com/oziev02/25-09-2025/internal/usecase"
)

type Config struct {
	Addr        string
	DataDir     string
	Concurrency int
	MaxFileSize int64
	Logger      *logging.Logger
}

type Service struct {
	uc *usecase.Scheduler
}

func Bootstrap(parent context.Context, cfg Config) (*Service, *http.Server, error) {
	store, err := storage.NewFSStore(cfg.DataDir, cfg.Logger)
	if err != nil {
		return nil, nil, fmt.Errorf("new store: %w", err)
	}

	dl := downloader.NewHTTPDownloader(cfg.MaxFileSize, cfg.Logger)

	uc := usecase.NewScheduler(store, dl, cfg.Concurrency, cfg.Logger)
	if err := uc.Restore(parent); err != nil {
		return nil, nil, fmt.Errorf("restore: %w", err)
	}

	h := httpadapter.NewHTTPHandler(uc, cfg.Logger)
	srv := &http.Server{Addr: cfg.Addr, Handler: h.Router()}

	s := &Service{uc: uc}
	return s, srv, nil
}

func (s *Service) BeginShutdown(ctx context.Context) error {
	return s.uc.BeginShutdown(ctx)
}

func (s *Service) Wait(ctx context.Context) error {
	ch := make(chan error, 1)
	go func() { ch <- s.uc.Wait(ctx) }()
	select {
	case <-ctx.Done():
		return errors.New("shutdown timeout")
	case err := <-ch:
		return err
	}
}
