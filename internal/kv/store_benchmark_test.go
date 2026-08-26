package kv

import (
	"strconv"
	"testing"
)

func BenchmarkStorePut(b *testing.B) {
	store := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Put("key", "value")
	}
}

func BenchmarkStoreGet(b *testing.B) {
	store := NewStore()
	store.Put("key", "value")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := store.Get("key"); !ok {
			b.Fatal("benchmark key disappeared")
		}
	}
}

func BenchmarkStoreGetParallel(b *testing.B) {
	store := NewStore()
	store.Put("key", "value")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, ok := store.Get("key"); !ok {
				b.Fatal("benchmark key disappeared")
			}
		}
	})
}

func BenchmarkStoreDelete(b *testing.B) {
	store := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Put("key", "value")
		store.Delete("key")
	}
}

func BenchmarkStoreSnapshot10KKeys(b *testing.B) {
	store := NewStore()
	for i := 0; i < 10_000; i++ {
		store.Put("key-"+strconv.Itoa(i), "value-"+strconv.Itoa(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.Snapshot(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreRestoreSnapshot10KKeys(b *testing.B) {
	source := NewStore()
	for i := 0; i < 10_000; i++ {
		source.Put("key-"+strconv.Itoa(i), "value-"+strconv.Itoa(i))
	}
	data, err := source.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	store := NewStore()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.RestoreSnapshot(data); err != nil {
			b.Fatal(err)
		}
	}
}
