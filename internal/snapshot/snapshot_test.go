package snapshot

import (
	"errors"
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
