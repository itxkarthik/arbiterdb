package main

import (
	"log"
	"strings"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func main() {
	store := kv.NewStore()
	wal := wal.NewWAL("data/wal.log")

	if err := recoverStore(store, wal); err != nil {
		log.Fatal(err)
	}

	// Temporary test data
	// store.Put("x", "10")
	// if err := wal.Append("PUT x 10"); err != nil {
	// 	log.Fatal(err)
	// }
	// val, ok := store.Get("x")
	// if ok {
	// 	log.Println("x =", val)
	// }
}

func applyRecord(store *kv.Store, record string) {
	parts := strings.Fields(record)

	if len(parts) < 2 {
		return
	}
	
	switch parts[0] {
	case "PUT":
		store.Put(parts[1], parts[2])
	case "DELETE":
		store.Delete(parts[1])
	}
}

func recoverStore(store *kv.Store, wal *wal.WAL) error{
	records, err := wal.Replay()
	if err != nil {
		return err
	}
	for _, record := range records {
		applyRecord(store, record)
	}
	return nil
}