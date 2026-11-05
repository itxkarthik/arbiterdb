package kv

import (
	"fmt"
	"sync"
	"testing"
)

func TestPutAndGet(t *testing.T) {
	s := NewStore()
	s.Put("key", "value")
	value, ok := s.Get("key")
	if !ok {
		t.Fatal("expected key to exist")
	}

	if value != "value" {
		t.Fatalf("expected value %q, got %q", "value", value)
	}
}

func TestGetMissingKey(t *testing.T) {
	s := NewStore()

	value, ok := s.Get("missing")

	if ok {
		t.Fatal("expected key to be missing")
	}

	if value != "" {
		t.Fatalf("expected empty value, got %q", value)
	}
}

func TestOverwrite(t *testing.T) {
	s := NewStore()
	s.Put("key", "value")
	s.Put("key", "new value")
	value, ok := s.Get("key")
	if !ok {
		t.Fatal("expected key to exist")
	}

	if value != "new value" {
		t.Fatalf("expected value %q, got %q", "new value", value)
	}
}

func TestDelete(t *testing.T) {
	s := NewStore()
	s.Put("key", "value")
	s.Delete("key")
	_, ok := s.Get("key")
	if ok {
		t.Fatal("expected key to be deleted")
	}
}

func TestDeleteMissingKey(t *testing.T) {
	s := NewStore()
	s.Delete("missing")
	_, ok := s.Get("missing")
	if ok {
		t.Fatal("expected key to be missing")
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewStore()

	var wg sync.WaitGroup

	for i := range 100 {
		wg.Go(func() {
			key := fmt.Sprintf("key-%d", i)
			value := fmt.Sprintf("value-%d", i)

			s.Put(key, value)

			got, ok := s.Get(key)
			if !ok {
				t.Errorf("expected %s to exist", key)
				return
			}

			if got != value {
				t.Errorf("expected %q, got %q", value, got)
			}
		})
	}
	wg.Wait()
}
