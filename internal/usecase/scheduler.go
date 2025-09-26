package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/oziev02/25-09-2025/internal/common/logging"
	"github.com/oziev02/25-09-2025/internal/domain"
)

type Scheduler struct {
	store domain.Store
	dl    domain.Downloader
	log   *logging.Logger

	mu        sync.Mutex
	tasks     map[string]*domain.Task
	clientIdx map[string]string // client_token -> taskID

	sem     chan struct{} // глобальный лимит на количество скачиваний
	closing chan struct{} // сигнал остановки

	wgTasks sync.WaitGroup // ждём завершения всех задач
}

func NewScheduler(store domain.Store, dl domain.Downloader, concurrency int, logger *logging.Logger) *Scheduler {
	if concurrency <= 0 {
		concurrency = 1
	}
	return &Scheduler{
		store: store, dl: dl, log: logger,
		tasks:     make(map[string]*domain.Task),
		clientIdx: make(map[string]string),
		sem:       make(chan struct{}, concurrency),
		closing:   make(chan struct{}),
	}
}

func (s *Scheduler) Restore(ctx context.Context) error {
	tasks, err := s.store.Load(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.tasks = tasks
	for id, t := range s.tasks {
		if t.ClientToken != "" {
			s.clientIdx[t.ClientToken] = id
		}
		// После рестарта: RUNNING/PAUSING -> PAUSED
		// а файлы IN_PROGRESS -> NEW
		if t.Status == domain.TaskRunning || t.Status == domain.TaskPausing {
			t.Status = domain.TaskPaused
			for i := range t.Files {
				if t.Files[i].Status == domain.FileInProgress {
					t.Files[i].Status = domain.FileNew
				}
			}
		}
	}
	s.mu.Unlock()
	return nil
}

func (s *Scheduler) BeginShutdown(ctx context.Context) error {
	close(s.closing) // перестаём брать новые задачи
	return nil
}

func (s *Scheduler) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wgTasks.Wait()
		close(done)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// ---- Commands ----

type NewTaskInput struct {
	ClientToken string
	URLs        []string
	TargetDir   string
}

type NewTaskOutput struct {
	TaskID  string
	Status  domain.TaskStatus
	Existed bool
}

func (s *Scheduler) CreateTask(ctx context.Context, in NewTaskInput) (NewTaskOutput, error) {
	if len(in.URLs) == 0 {
		return NewTaskOutput{}, errors.New("no urls provided")
	}

	// Валидация и очистка URL
	clean := make([]string, 0, len(in.URLs))
	for _, raw := range in.URLs {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return NewTaskOutput{}, fmt.Errorf("invalid url: %q", raw)
		}
		clean = append(clean, u.String())
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// идемпотентность — если client_token уже был
	if in.ClientToken != "" {
		if id, ok := s.clientIdx[in.ClientToken]; ok {
			t := s.tasks[id]
			return NewTaskOutput{TaskID: t.ID, Status: t.Status, Existed: true}, nil
		}
	}

	// новая задача
	id := uuid.NewString()
	dir := in.TargetDir
	if dir == "" {
		dir = id
	}

	files := make([]domain.FileItem, 0, len(clean))
	for _, u := range clean {
		name := sanitizeFileName(filepath.Base(u))
		if name == "" {
			name = hashName(u)
		}
		files = append(files, domain.FileItem{
			URL:      u,
			FileName: name,
			Status:   domain.FileNew,
		})
	}

	t := &domain.Task{
		ID:          id,
		ClientToken: in.ClientToken,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
		Status:      domain.TaskPending,
		URLs:        clean,
		OutputDir:   dir,
		Files:       files,
	}

	s.tasks[id] = t
	if in.ClientToken != "" {
		s.clientIdx[in.ClientToken] = id
	}

	_ = s.store.AppendEvent(context.Background(), map[string]any{"type": "task_created", "id": id})
	_ = s.store.SaveSnapshot(context.Background(), s.tasks)

	// !!! ВАЖНО: теперь задачи запускаются на фоне через context.Background()
	s.startTaskLocked(context.Background(), id)

	return NewTaskOutput{TaskID: id, Status: t.Status, Existed: false}, nil
}

func sanitizeFileName(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, "..", "_")
	s = strings.ReplaceAll(s, "/", "_")
	s = strings.ReplaceAll(s, "\\", "_")
	if s == "" {
		s = "file"
	}
	return s
}

func hashName(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func (s *Scheduler) startTaskLocked(ctx context.Context, id string) {
	t := s.tasks[id]
	t.Status = domain.TaskRunning
	t.UpdatedAt = time.Now().UTC()
	s.wgTasks.Add(1)
	go func() {
		defer s.wgTasks.Done()
		s.runTask(ctx, t)
	}()
}

func (s *Scheduler) runTask(ctx context.Context, t *domain.Task) {
	var fwg sync.WaitGroup

	for i := range t.Files {
		select {
		case <-s.closing:
			t.Status = domain.TaskPausing
			_ = s.store.SaveSnapshot(context.Background(), s.snapshot())
			return
		default:
		}

		if t.Files[i].Status == domain.FileDone {
			continue
		}

		if t.Files[i].Status != domain.FileNew {
			t.Files[i].Status = domain.FileNew
		}

		s.sem <- struct{}{}
		fwg.Add(1)
		fi := &t.Files[i]
		go func(fi *domain.FileItem) {
			defer func() {
				<-s.sem
				fwg.Done()
			}()
			// !!! Теперь этот контекст живёт 30 минут независимо от HTTP-запроса
			cctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			defer cancel()

			for attempt := 1; attempt <= 3; attempt++ {
				err := s.dl.Download(cctx, t.ID, fi, t.OutputDir)
				if err == nil {
					return
				}
				fi.Status = domain.FileStatusError
				fi.ErrorMsg = err.Error()
				time.Sleep(time.Duration(attempt*attempt) * time.Second) // backoff
			}
		}(fi)
	}

	fwg.Wait()

	// подсчёт итогового статуса задачи
	errs := 0
	done := 0
	for i := range t.Files {
		switch t.Files[i].Status {
		case domain.FileDone:
			done++
		case domain.FileStatusError:
			errs++
		}
	}

	switch {
	case errs == 0 && done == len(t.Files):
		t.Status = domain.TaskCompleted
	case done > 0:
		t.Status = domain.TaskPartial
	default:
		t.Status = domain.TaskFailed
	}
	t.UpdatedAt = time.Now().UTC()

	_ = s.store.SaveSnapshot(context.Background(), s.snapshot())
}

func (s *Scheduler) snapshot() map[string]*domain.Task {
	cpy := make(map[string]*domain.Task, len(s.tasks))
	for k, v := range s.tasks {
		cpy[k] = v
	}
	return cpy
}

// ---- Queries ----

type TaskView struct {
	Task *domain.Task
}

func (s *Scheduler) GetTask(ctx context.Context, id string) (*TaskView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, fmt.Errorf("task not found")
	}
	return &TaskView{Task: t}, nil
}
