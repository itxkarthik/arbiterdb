package raft

import (
	"encoding/json"
	"fmt"
	"strings"
)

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
	CommandBeginJointConfiguration
	CommandFinalizeConfiguration
	CommandNoop
	// CommandRemoveMember drops a non-voting member (Key is its ID). Appended
	// last: command types are stored by number in the log.
	CommandRemoveMember
)

func (c CommandType) String() string {
	switch c {
	case CommandPut:
		return "PUT"
	case CommandDelete:
		return "DELETE"
	case CommandAddLearner:
		return "ADD_LEARNER"
	case CommandBeginJointConfiguration:
		return "BEGIN_JOINT_CONFIGURATION"
	case CommandFinalizeConfiguration:
		return "FINALIZE_CONFIGURATION"
	case CommandNoop:
		return "NOOP"
	case CommandRemoveMember:
		return "REMOVE_MEMBER"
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
	if c.Type == CommandNoop {
		if c.RequestID != "" || c.Key != "" || c.Value != "" {
			return fmt.Errorf("NOOP command cannot contain a request ID, key, or value")
		}
		return nil
	}
	if c.Type == CommandBeginJointConfiguration || c.Type == CommandFinalizeConfiguration {
		if c.Key != "" || c.RequestID != "" {
			return fmt.Errorf("configuration commands cannot contain a key or request ID")
		}
		var configuration VoterConfiguration
		if err := json.Unmarshal([]byte(c.Value), &configuration); err != nil {
			return fmt.Errorf("decode voter configuration: %w", err)
		}
		if err := configuration.Validate(); err != nil {
			return err
		}
		if c.Type == CommandBeginJointConfiguration && !configuration.Joint {
			return fmt.Errorf("begin joint configuration requires a joint configuration")
		}
		if c.Type == CommandFinalizeConfiguration && configuration.Joint {
			return fmt.Errorf("finalize configuration requires a stable configuration")
		}
		return nil
	}
	if c.Key == "" {
		return fmt.Errorf("key is required")
	}

	switch c.Type {
	case CommandAddLearner:
		return validateLearner(Peer{ID: c.Key, Address: c.Value, Role: MemberLearner})
	case CommandRemoveMember:
		if c.Value != "" || c.RequestID != "" || strings.ContainsAny(c.Key, " \t\r\n") {
			return fmt.Errorf("REMOVE_MEMBER takes only a member ID without whitespace")
		}
		return nil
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
