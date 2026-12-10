package statemachine

import (
	"encoding/json"
	"reflect"
	"testing"
	"unicode/utf8"
)

// Any WAL line either fails to decode or decodes to a valid command that
// survives being written back in the current record format (#24).
func FuzzDecodeWALRecord(f *testing.F) {
	for _, seed := range []string{
		`{"index":3,"term":1,"command":{"type":1,"key":"a","value":"1","request_id":"r"}}`,
		`{"type":2,"key":"a"}`,
		"PUT a hello world",
		"DELETE a",
		"PUT a",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, line string) {
		// Keys arrive as protobuf strings, which are valid UTF-8; JSON cannot
		// carry other bytes, so only a hand-made legacy line could hold them.
		if !utf8.ValidString(line) {
			return
		}
		record, command, err := decodeWALRecord(line)
		if err != nil {
			return
		}
		if err := command.Validate(); err != nil {
			t.Fatalf("decoded invalid command %+v: %v", command, err)
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		again, againCommand, err := decodeWALRecord(string(encoded))
		if err != nil || !reflect.DeepEqual(again, record) || !reflect.DeepEqual(againCommand, command) {
			t.Fatalf("re-decoded %s = %+v, %v; want %+v", encoded, again, err, record)
		}
	})
}
