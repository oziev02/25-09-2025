package domain

import "context"

type Store interface {
	SaveSnapshot(ctx context.Context, tasks map[string]*Task) error
	AppendEvent(ctx context.Context, ev any) error
	Load(ctx context.Context) (map[string]*Task, error)
	DataDir() string
}

type Downloader interface {
	Download(ctx context.Context, tID string, fi *FileItem, outputDir string) error
}
