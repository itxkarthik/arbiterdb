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
	
	w.mu.Lock()
	defer w.mu.Unlock()
	
	os.MkdirAll(filepath.Dir(w.filename), 0755)
	file, err := os.OpenFile(w.filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer file.Close()
	
	_, err = file.WriteString(record + "\n")
	if err != nil {
		return err
	}
	return file.Sync()
}

func (w *WAL) Replay() ([]string, error) {	
	data, err := os.ReadFile(w.filename)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, err
	}
	
	return recordSeparator(data), nil
}

func recordSeparator(data []byte) []string {
	lines := strings.Split(string(data), "\n")

	var records []string

	for _, line := range lines {
		if line != "" {
			records = append(records, line)
		}
	}
	return records
}