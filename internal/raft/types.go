package raft

import "fmt"

type State uint8

const (
	StateFollower State = iota
	StateCandidate
	StateLeader
)

func (s State) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	default:
		return "unknown"
	}
}

type CommandType uint8

const (
	CommandUnknown CommandType = iota
	CommandPut
	CommandDelete
	CommandAddLearner
)

func (c CommandType) String() string {
	switch c {
	case CommandPut:
		return "PUT"
	case CommandDelete:
		return "DELETE"
	case CommandAddLearner:
		return "ADD_LEARNER"
	default:
		return "UNKNOWN"
	}
}

type Command struct {
	RequestID string      `json:"request_id,omitempty"`
	Type      CommandType `json:"type"`
	Key       string      `json:"key"`
	Value     string      `json:"value"`
}

func (c Command) Validate() error {
	if c.Key == "" {
		return fmt.Errorf("key is required")
	}

	switch c.Type {
	case CommandAddLearner:
		return validateLearner(Peer{ID: c.Key, Address: c.Value, Role: MemberLearner})
	case CommandPut:
		if c.Key == "" {
			return fmt.Errorf("key is required")
		}
		return nil
	case CommandDelete:
		if c.Key == "" {
			return fmt.Errorf("key is required")
		}

		if c.Value != "" {
			return fmt.Errorf("value is not allowed for DELETE command")
		}
		return nil
	default:
		return fmt.Errorf("unknown command type %d", c.Type)
	}
}

type LogEntry struct {
	Index   uint64  `json:"index"`
	Term    uint64  `json:"term"`
	Command Command `json:"command"`
}

type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command Command
}

// AppliedMsg acknowledges the result of applying an ApplyMsg to the state machine.
type AppliedMsg struct {
	Index uint64
	Term  uint64
	Err   error
}
