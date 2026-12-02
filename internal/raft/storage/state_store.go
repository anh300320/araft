package storage

import "github.com/anh300320/araft/internal/raft/types"

type NodeState struct {
	Term     types.Term     `json:"term"`
	VotedFor types.ServerID `json:"voted_for"`
}

type StateStore interface {
	UpdateState(state NodeState) error
	GetState() (*NodeState, error)
}
