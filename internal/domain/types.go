package domain

import "time"

type TaskStatus string

const (
	TaskPending   TaskStatus = "PENDING"
	TaskRunning   TaskStatus = "RUNNING"
	TaskPausing   TaskStatus = "PAUSING"
	TaskPaused    TaskStatus = "PAUSED"
	TaskCompleted TaskStatus = "COMPLETED"
	TaskFailed    TaskStatus = "FAILED"
	TaskCanceled  TaskStatus = "CANCELED"
	TaskPartial   TaskStatus = "PARTIAL"
)

type FileStatus string

const (
	FileNew         FileStatus = "NEW"
	FileInProgress  FileStatus = "IN_PROGRESS"
	FileDone        FileStatus = "DONE"
	FileStatusError FileStatus = "ERROR"
	FileSkipped     FileStatus = "SKIPPED"
)

type Task struct {
	ID          string
	ClientToken string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	Status      TaskStatus
	URLs        []string
	OutputDir   string
	Files       []FileItem
	Errors      []FileError
}

type FileItem struct {
	URL        string
	FileName   string
	Status     FileStatus
	BytesDone  int64
	BytesTotal int64
	ETag       string
	ModTime    time.Time
	ErrorMsg   string
}

type FileError struct {
	URL   string
	Error string
}
