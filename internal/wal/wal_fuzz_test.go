package wal

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Any bytes in the WAL file replay to non-empty single-line records, and the
// next append lands right after them (#24).
func FuzzWALReplay(f *testing.F) {
	for _, seed := range []string{"", "a\n", "a\nb\n", "a\nb", "\n\n", "a\r\nb\n"} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		log := NewWAL(path)
		defer log.Close()
		records, err := log.Replay()
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			if record == "" || strings.Contains(record, "\n") {
				t.Fatalf("replayed bad record %q", record)
			}
		}
		if err := log.Append("next"); err != nil {
			t.Fatal(err)
		}
		after, err := log.Replay()
		if err != nil || !reflect.DeepEqual(after, append(records, "next")) {
			t.Fatalf("after append = %q, %v; want %q plus next", after, err, records)
		}
	})
}
