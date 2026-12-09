package transport

import (
	"fmt"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
)

func raftLogEntryToProto(entry raft.LogEntry) *api.RaftLogEntry {
	return &api.RaftLogEntry{
		Index:       entry.Index,
		Term:        entry.Term,
		CommandType: raftCommandTypeToProto(entry.Command.Type),
		Key:         entry.Command.Key,
		Value:       entry.Command.Value,
		RequestId:   entry.Command.RequestID,
	}
}

func protoLogEntryToRaft(entry *api.RaftLogEntry) (raft.LogEntry, error) {
	if entry == nil {
		return raft.LogEntry{}, fmt.Errorf("log entry cannot be nil")
	}
	commandType, err := protoCommandTypeToRaft(
		entry.GetCommandType(),
	)
	if err != nil {
		return raft.LogEntry{}, err
	}

	return raft.LogEntry{
		Index: entry.GetIndex(),
		Term:  entry.GetTerm(),
		Command: raft.Command{
			RequestID: entry.GetRequestId(),
			Type:      commandType,
			Key:       entry.GetKey(),
			Value:     entry.GetValue(),
		},
	}, nil
}

func raftCommandTypeToProto(commandType raft.CommandType) api.RaftCommandType {
	switch commandType {
	case raft.CommandPut:
		return api.RaftCommandType_RAFT_COMMAND_PUT
	case raft.CommandDelete:
		return api.RaftCommandType_RAFT_COMMAND_DELETE
	case raft.CommandAddLearner:
		return api.RaftCommandType_RAFT_COMMAND_ADD_LEARNER
	case raft.CommandBeginJointConfiguration:
		return api.RaftCommandType_RAFT_COMMAND_BEGIN_JOINT_CONFIGURATION
	case raft.CommandFinalizeConfiguration:
		return api.RaftCommandType_RAFT_COMMAND_FINALIZE_CONFIGURATION
	case raft.CommandNoop:
		return api.RaftCommandType_RAFT_COMMAND_NOOP
	case raft.CommandRemoveMember:
		return api.RaftCommandType_RAFT_COMMAND_REMOVE_MEMBER
	default:
		return api.RaftCommandType_RAFT_COMMAND_UNKNOWN
	}
}

func protoCommandTypeToRaft(commandType api.RaftCommandType) (raft.CommandType, error) {
	switch commandType {
	case api.RaftCommandType_RAFT_COMMAND_PUT:
		return raft.CommandPut, nil
	case api.RaftCommandType_RAFT_COMMAND_DELETE:
		return raft.CommandDelete, nil
	case api.RaftCommandType_RAFT_COMMAND_ADD_LEARNER:
		return raft.CommandAddLearner, nil
	case api.RaftCommandType_RAFT_COMMAND_BEGIN_JOINT_CONFIGURATION:
		return raft.CommandBeginJointConfiguration, nil
	case api.RaftCommandType_RAFT_COMMAND_FINALIZE_CONFIGURATION:
		return raft.CommandFinalizeConfiguration, nil
	case api.RaftCommandType_RAFT_COMMAND_NOOP:
		return raft.CommandNoop, nil
	case api.RaftCommandType_RAFT_COMMAND_REMOVE_MEMBER:
		return raft.CommandRemoveMember, nil
	default:
		return raft.CommandUnknown, fmt.Errorf("unknown command type: %v", commandType)
	}
}
