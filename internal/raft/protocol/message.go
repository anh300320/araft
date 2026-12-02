package protocol

import "github.com/anh300320/araft/internal/raft/types"

type VoteRequest struct {
	CandidateID  types.ServerID
	Term         types.Term
	LastLogIndex types.LogIndex
	LastLogTerm  types.Term
}

type VoteResponse struct {
	Term        types.Term
	VoteGranted bool
}

type AppendEntriesRequest struct {
	Term              types.Term
	MasterID          types.ServerID
	PrevLogIndex      types.LogIndex
	PrevLogTerm       types.Term
	LeaderCommitIndex types.LogIndex
	LogEntry          []types.LogEntry
}

type AppendEntriesResponse struct {
	Term        types.Term
	IsSucceeded bool

	LastLogIndex types.LogIndex
	LastLogTerm  types.Term
}

type PreVoteRequest struct {
	HypotheticalTerm types.Term
	ServerID         types.ServerID
	LastLogIndex     types.LogIndex
	LastLogTerm      types.Term
}

type PreVoteResponse struct {
	Term    types.Term
	Granted bool
}

type ClientAppendEntryRequest struct {
	Data string
}

type ClientAppendEntryResponse struct {
	IsSucceeded bool
}

type Event int

const (
	EventAppendEntries Event = iota
	EventPreVote
	EventVote
	EventClientAppendEntry
)

type EventMessage struct {
	Event        Event
	Body         any
	ResponseChan chan any
}
