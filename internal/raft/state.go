package raft

import (
	"github.com/anh300320/araft/internal/raft/protocol"
	"github.com/anh300320/araft/internal/raft/types"
)

type State interface {
	Run()
	Stop()
	IsRunning() bool

	GetTransition() chan *ChangeStateEvent
	HandleAppendEntries(request protocol.AppendEntriesRequest) (*ChangeStateEvent, protocol.AppendEntriesResponse, error)
	HandleVote(request protocol.VoteRequest) (*ChangeStateEvent, protocol.VoteResponse, error)
	HandlePreVote(request protocol.PreVoteRequest) (*ChangeStateEvent, protocol.PreVoteResponse, error)
	HandleClientAppendEntry(request protocol.ClientAppendEntryRequest) (protocol.ClientAppendEntryResponse, error)
}

type ChangeStateEvent struct {
	NextState State
	Term      types.Term
	VotedFor  types.ServerID
}
