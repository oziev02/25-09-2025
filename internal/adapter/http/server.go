package httpadapter

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/oziev02/25-09-2025/internal/common/logging"
	"github.com/oziev02/25-09-2025/internal/usecase"
)

type Handler struct {
	uc  *usecase.Scheduler
	log *logging.Logger
}

func NewHTTPHandler(uc *usecase.Scheduler, logger *logging.Logger) *Handler {
	return &Handler{uc: uc, log: logger}
}

func (h *Handler) Router() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})
	mux.HandleFunc("/tasks", h.handleTasks)
	mux.HandleFunc("/tasks/", h.handleTaskByID)
	return withLogging(h.log, mux)
}

func (h *Handler) handleTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var req CreateTaskRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid json"})
			return
		}
		if len(req.URLs) == 0 {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "urls is required"})
			return
		}
		out, err := h.uc.CreateTask(r.Context(), usecase.NewTaskInput{
			ClientToken: req.ClientToken,
			URLs:        req.URLs,
			TargetDir:   req.TargetDir,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
			return
		}
		code := http.StatusAccepted
		if out.Existed {
			code = http.StatusOK
		}
		writeJSON(w, code, CreateTaskResponse{TaskID: out.TaskID, Status: string(out.Status), Existed: out.Existed})
		return
	}
	w.WriteHeader(http.StatusMethodNotAllowed)
}

func (h *Handler) handleTaskByID(w http.ResponseWriter, r *http.Request) {
	// /tasks/{id}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/tasks/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	id := parts[0]
	switch r.Method {
	case http.MethodGet:
		v, err := h.uc.GetTask(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusNotFound, ErrorResponse{Error: "task not found"})
			return
		}
		writeJSON(w, http.StatusOK, TaskResponseFromDomain(v.Task))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
