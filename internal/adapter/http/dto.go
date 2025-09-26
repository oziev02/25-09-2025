package httpadapter

import (
	"github.com/oziev02/25-09-2025/internal/domain"
	"time"
)

type CreateTaskRequest struct {
	ClientToken string   `json:"client_token"`
	URLs        []string `json:"urls"`
	TargetDir   string   `json:"target_dir"`
}

type CreateTaskResponse struct {
	TaskID  string `json:"task_id"`
	Status  string `json:"status"`
	Existed bool   `json:"existed"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

type TaskViewResponse struct {
	TaskID    string             `json:"task_id"`
	Status    string             `json:"status"`
	CreatedAt string             `json:"created_at"`
	UpdatedAt string             `json:"updated_at"`
	Total     int                `json:"total"`
	Done      int                `json:"done"`
	Errors    []domain.FileError `json:"errors"`
	Files     []FileItemResponse `json:"files"`
	OutputDir string             `json:"output_dir"`
}

type FileItemResponse struct {
	URL        string `json:"url"`
	Filename   string `json:"filename"`
	Status     string `json:"status"`
	BytesTotal int64  `json:"bytes_total"`
	BytesDone  int64  `json:"bytes_done"`
}

func TaskResponseFromDomain(t *domain.Task) TaskViewResponse {
	done := 0
	files := make([]FileItemResponse, 0, len(t.Files))
	for _, f := range t.Files {
		if f.Status == domain.FileDone {
			done++
		}
		files = append(files, FileItemResponse{
			URL: f.URL, Filename: f.FileName, Status: string(f.Status), BytesTotal: f.BytesTotal, BytesDone: f.BytesDone,
		})
	}
	return TaskViewResponse{
		TaskID: t.ID, Status: string(t.Status), CreatedAt: t.CreatedAt.Format(time.RFC3339),
		UpdatedAt: t.UpdatedAt.Format(time.RFC3339), Total: len(t.Files), Done: done,
		Errors: t.Errors, Files: files, OutputDir: t.OutputDir,
	}
}
