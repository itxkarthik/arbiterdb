package kv
import "testing"

func TestStore(t *testing.T) {
	s := NewStore()
	s.Put("key", "value")
	value, ok := s.Get("key")
	if !ok || value != "value" {
		t.Errorf("expected value 'value', got '%s'", value)
	}
	s.Delete("key")
	_, ok = s.Get("key")
	if ok {
		t.Errorf("expected key to be deleted")
	}
}
