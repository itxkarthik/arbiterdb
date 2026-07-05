package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type WAL struct {
	mu    sync.Mutex
	filename string
}

func NewWAL(filename string) *WAL {
	return &WAL{
		filename: filename,
	}
}

func (w *WAL) Append(record string) error {
	if strings.TrimSpace(record) == "" {
		return fmt.Errorf("WAL record cannot be empty")
	}

	if strings.ContainsAny(record, "\r\n") {
		return fmt.Errorf("WAL record cannot contain newline characters")
	}
	
	w.mu.Lock()
	defer w.mu.Unlock()
	
	if err := os.MkdirAll(filepath.Dir(w.filename), 0o755); err != nil {
		return fmt.Errorf("failed to create WAL directory: %w", err)
	}
	
	file, err := os.OpenFile(w.filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("failed to open WAL file: %w", err)
	}
	defer file.Close()
	
	_, err = file.WriteString(record + "\n")
	if err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("failed to sync WAL file: %w", err)
	}

	return nil
}

func (w *WAL) Replay() ([]string, error) {	
	data, err := os.ReadFile(w.filename)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("failed to read WAL file: %w", err)
	}
	
	return recordSeparator(data), nil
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