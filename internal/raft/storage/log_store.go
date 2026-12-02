package storage

import "github.com/anh300320/araft/internal/raft/types"

type LogStore interface {
	AppendEntry(logEntry types.LogEntry) (types.LogEntry, error)
	GetLogEntriesStartAt(logIndex types.LogIndex, limit int) ([]types.LogEntry, error)
	GetLogEntriesFromTermBeginning(term types.Term, limit int) ([]types.LogEntry, error)
}
