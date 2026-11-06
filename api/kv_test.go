package api

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestMembershipProgressWireRoundTrip(t *testing.T) {
	original := &ListMembersResponse{
		SelfId: "node1", SelfRole: "voter", IsLeader: true, Term: 8, CommitIndex: 42,
		Members: []*Member{
			{Id: "node4", Address: "localhost:8083", Role: "learner", MatchIndex: 42, ProgressKnown: true, Ready: true},
			{Id: "node5", Role: "learner", MatchIndex: 40, ReplicationLag: 2, ProgressKnown: true},
			{Id: "node6", Role: "learner"},
		},
	}
	encoded, err := proto.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ListMembersResponse
	if err := proto.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(original, &decoded) {
		t.Fatalf("round trip = %v, want %v", &decoded, original)
	}
}

func TestWaitLearnerWireRoundTrip(t *testing.T) {
	for _, original := range []proto.Message{
		&WaitLearnerRequest{Id: "node4"},
		&WaitLearnerResponse{Id: "node4", Term: 8, TargetIndex: 42, MatchIndex: 44},
	} {
		encoded, err := proto.Marshal(original)
		if err != nil {
			t.Fatal(err)
		}
		decoded := original.ProtoReflect().New().Interface()
		if err := proto.Unmarshal(encoded, decoded); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(original, decoded) {
			t.Fatalf("round trip = %v, want %v", decoded, original)
		}
	}
}
