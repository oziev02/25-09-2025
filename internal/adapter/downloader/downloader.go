package downloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/oziev02/25-09-2025/internal/common/logging"
	"github.com/oziev02/25-09-2025/internal/domain"
)

type HTTPDownloader struct {
	maxSize int64
	log     *logging.Logger
	client  *http.Client
}

func NewHTTPDownloader(maxSize int64, l *logging.Logger) *HTTPDownloader {
	return &HTTPDownloader{
		maxSize: maxSize,
		log:     l,
		client:  &http.Client{Timeout: 60 * time.Second},
	}
}

func (d *HTTPDownloader) Download(ctx context.Context, taskID string, fi *domain.FileItem, outDir string) error {
	// Рабочая папка задачи
	base := filepath.Join("var", "data", "tasks", taskID, outDir)
	if err := os.MkdirAll(base, 0o755); err != nil {
		return err
	}
	finalPath := filepath.Join(base, fi.FileName)
	partPath := finalPath + ".part"

	// ============
	// HEAD: пробуем получить метаданные, но НЕ считаем ошибку фатальной
	// ============
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, fi.URL, nil)
	req.Header.Set("User-Agent", "downloader/1.0")
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := d.client.Do(req)
	var acceptRanges bool
	if err == nil && resp != nil {
		resp.Body.Close()
		if resp.StatusCode < 400 {
			if strings.EqualFold(resp.Header.Get("Accept-Ranges"), "bytes") {
				acceptRanges = true
			}
			if cl := resp.Header.Get("Content-Length"); cl != "" {
				if n, _ := strconv.ParseInt(cl, 10, 64); n > 0 {
					fi.BytesTotal = n
				}
			}
			fi.ETag = resp.Header.Get("ETag")
		} else {
			d.log.Info("head_non_2xx", logging.KV{"url": fi.URL, "code": resp.StatusCode})
		}
	} else if err != nil {
		d.log.Info("head_failed", logging.KV{"url": fi.URL, "error": err.Error()})
	}

	// ============
	// Вычисляем offset из .part
	// ============
	var offset int64
	if st, err := os.Stat(partPath); err == nil {
		offset = st.Size()
	}
	// Если сервер не поддерживает Range, начинать заново
	if offset > 0 && !acceptRanges {
		offset = 0
	}
	// Если знаем общий размер и offset странный — тоже с нуля
	if fi.BytesTotal > 0 && offset > fi.BytesTotal {
		offset = 0
	}

	// ============
	// GET (c явными заголовками)
	// ============
	req, _ = http.NewRequestWithContext(ctx, http.MethodGet, fi.URL, nil)
	req.Header.Set("User-Agent", "downloader/1.0")
	req.Header.Set("Accept-Encoding", "identity")
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}

	resp, err = d.client.Do(req)
	if err != nil {
		d.log.Error("get_failed", logging.KV{"url": fi.URL, "error": err.Error()})
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		d.log.Error("get_non_2xx", logging.KV{"url": fi.URL, "code": resp.StatusCode})
		return fmt.Errorf("http status %d", resp.StatusCode)
	}

	// ============
	// Подготовим файл .part к записи
	// Если мы просили Range, но сервер вернул 200 (игнорировал Range),
	// то нужно перезаписать файл с нуля.
	// ============
	writeFromOffset := offset
	if offset > 0 && resp.StatusCode == http.StatusOK {
		// сервер проигнорировал Range
		writeFromOffset = 0
	}

	flag := os.O_CREATE | os.O_WRONLY
	if writeFromOffset == 0 {
		flag |= os.O_TRUNC
	}
	f, err := os.OpenFile(partPath, flag, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	if writeFromOffset > 0 {
		if _, err = f.Seek(writeFromOffset, io.SeekStart); err != nil {
			return err
		}
	}

	// ============
	// Запись тела
	// ============
	fi.Status = domain.FileInProgress
	buf := make([]byte, 128*1024)
	var written int64 = writeFromOffset

	for {
		// Лимит размера файла (жёсткий)
		if d.maxSize > 0 && written >= d.maxSize {
			d.log.Error("size_limit_exceeded", logging.KV{
				"url":       fi.URL,
				"max_bytes": d.maxSize,
			})
			return errors.New("max size exceeded")
		}

		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			wn, werr := f.Write(buf[:n])
			written += int64(wn)
			fi.BytesDone = written
			if werr != nil {
				return werr
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return rerr
		}
	}

	if err := f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(partPath, finalPath); err != nil {
		return err
	}

	fi.Status = domain.FileDone
	return nil
}
