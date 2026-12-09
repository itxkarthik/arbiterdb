package snapshot

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func TestFileStoreSaveAndLoad(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	want := Snapshot{Metadata: Metadata{LastIncludedIndex: 10, LastIncludedTerm: 3}, Data: []byte("state")}
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	want.Metadata.Checksum = DataChecksum(want.Data)
	if got.Metadata != want.Metadata || string(got.Data) != string(want.Data) {
		t.Fatalf("loaded snapshot = %#v, want %#v", got, want)
	}
}

func TestFileStoreLoadMissing(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Load()
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Load error = %v, want ErrNotFound", err)
	}
}

// Load verifies the stored checksum, so a snapshot damaged on disk is reported
// instead of restored (#20). Snapshots from before checksums still load.
func TestFileStoreLoadVerifiesChecksum(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(Snapshot{Metadata: Metadata{LastIncludedIndex: 1, LastIncludedTerm: 1}, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(store.path)
	if err != nil {
		t.Fatal(err)
	}
	// "state" is stored base64-encoded as "c3RhdGU="; "c3RhdGF=" decodes to other bytes.
	corrupted := bytes.Replace(saved, []byte("c3RhdGU="), []byte("c3RhdGF="), 1)
	if bytes.Equal(corrupted, saved) {
		t.Fatal("test setup: encoded data not found")
	}
	if err := os.WriteFile(store.path, corrupted, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load of corrupted snapshot: error = %v, want ErrCorrupt", err)
	}

	legacy := []byte(`{"metadata":{"last_included_index":1,"last_included_term":1},"data":"c3RhdGU="}`)
	if err := os.WriteFile(store.path, legacy, 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Load(); err != nil || string(got.Data) != "state" {
		t.Fatalf("legacy snapshot = %q, %v", got.Data, err)
	}
}
