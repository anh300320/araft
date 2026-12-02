// Package types holds the basic Raft types shared by the protocol, storage and
// raft packages. It imports nothing, so any package can use it without cycles.
package types

type Term = int32
type LogIndex = int64
type ServerID = int32
type LogData = string

type LogEntry struct {
	Index LogIndex
	Term  Term
	Data  LogData
}
