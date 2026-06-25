package wal

import "testing"

func TestWAL(t *testing.T) {
	w := NewWAL("data/test.log")
	err := w.Append("PUT name John")
	if err != nil {
		t.Fatal(err)
	}
	err = w.Append("PUT age 30")
	if err != nil {
		t.Fatal(err)
	}
	err = w.Append("DELETE name")
	if err != nil {
		t.Fatal(err)
	}
	err = w.Append("")
	if err != nil {
		t.Fatal(err)
	}

	records, _ := w.Replay()
	if len(records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(records))
	}
	if records[0] != "PUT name John" {
		t.Fatalf("expected 'PUT name John', got %s", records[0])
	}
	if records[1] != "PUT age 30" {
		t.Fatalf("expected 'PUT age 30', got %s", records[1])
	}
	if records[2] != "DELETE name" {
		t.Fatalf("expected 'DELETE name', got %s", records[2])
	}
}
