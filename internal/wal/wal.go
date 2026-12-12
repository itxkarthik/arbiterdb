// Package wal implements the append-only, fsync-on-write log used to recover
// the state machine after a restart.
package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// WAL is an append-only log of text records in one file.
type WAL struct {
	mu       sync.Mutex
	filename string
	// file is the append handle, opened on first use and kept open so each
	// record costs one write and one fsync. It is dropped whenever the file is
	// replaced or truncated, since it would then point at the old contents.
	file *os.File
}

// NewWAL returns a WAL backed by filename; the file is created on first append.
func NewWAL(filename string) *WAL {
	return &WAL{
		filename: filename,
	}
}

// Append durably adds record, which must not be blank, to the log.
func (w *WAL) Append(record string) error {
	if strings.TrimSpace(record) == "" {
		return fmt.Errorf("WAL record cannot be empty")
	}

	if strings.ContainsAny(record, "\r\n") {
		return fmt.Errorf("WAL record cannot contain newline characters")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		if err := os.MkdirAll(filepath.Dir(w.filename), 0o755); err != nil {
			return fmt.Errorf("failed to create WAL directory: %w", err)
		}
		file, err := os.OpenFile(w.filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return fmt.Errorf("failed to open WAL file: %w", err)
		}
		w.file = file
	}

	if _, err := w.file.WriteString(record + "\n"); err != nil {
		w.closeLocked()
		return fmt.Errorf("failed to write to WAL: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		w.closeLocked()
		return fmt.Errorf("failed to sync WAL file: %w", err)
	}

	return nil
}

// Close releases the append handle; a later Append reopens the file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closeLocked()
}

func (w *WAL) closeLocked() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

// Reset atomically removes all records. It is used after installing a Raft
// snapshot because that snapshot becomes the state-machine recovery base.
func (w *WAL) Reset() error {
	return w.Rewrite(nil)
}

// Rewrite atomically replaces the WAL with records: a crash leaves either the
// old file or the new one, never a mix.
func (w *WAL) Rewrite(records []string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.closeLocked()

	if err := os.MkdirAll(filepath.Dir(w.filename), 0o755); err != nil {
		return fmt.Errorf("failed to create WAL directory: %w", err)
	}
	temporary := w.filename + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("failed to create temporary WAL: %w", err)
	}
	for _, record := range records {
		if _, err := file.WriteString(record + "\n"); err != nil {
			_ = file.Close()
			return fmt.Errorf("failed to write temporary WAL: %w", err)
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("failed to sync temporary WAL: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close temporary WAL: %w", err)
	}
	if err := os.Rename(temporary, w.filename); err != nil {
		return fmt.Errorf("replace WAL: %w", err)
	}
	directory, err := os.Open(filepath.Dir(w.filename))
	if err != nil {
		return fmt.Errorf("open WAL directory: %w", err)
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return fmt.Errorf("sync WAL directory: %w", err)
	}
	return nil
}

// Replay returns every record in order; a missing file has none.
func (w *WAL) Replay() ([]string, error) {
	data, err := os.ReadFile(w.filename)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("failed to read WAL file: %w", err)
	}

	// Append fsyncs a whole "record\n" before acknowledging, so a final line
	// without '\n' was never acknowledged. Truncate it so the next append does
	// not land after the garbage.
	if end := bytes.LastIndexByte(data, '\n'); end != len(data)-1 {
		data = data[:end+1]
		w.mu.Lock()
		_ = w.closeLocked()
		w.mu.Unlock()
		if err := truncateAndSync(w.filename, int64(len(data))); err != nil {
			return nil, fmt.Errorf("truncate torn WAL tail: %w", err)
		}
	}

	return recordSeparator(data), nil
}

func truncateAndSync(path string, size int64) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(size); err != nil {
		return err
	}
	return file.Sync()
}

func recordSeparator(data []byte) []string {
	lines := strings.Split(string(data), "\n")
	records := make([]string, 0, len(lines))

	for _, line := range lines {
		if line != "" {
			records = append(records, line)
		}
	}
	return records
}
