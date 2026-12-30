package raft

import (
	"sync"
	"time"

	"github.com/anh300320/araft/internal/raft/protocol"
	"go.uber.org/zap"
)

type Candidate struct {
	raft      *Raft
	isRunning bool

	electionTimer *time.Timer

	transition chan *ChangeStateEvent
	stopSignal chan struct{}
	done       chan struct{}
}

func newCandidate(r *Raft) *Candidate {
	return &Candidate{
		raft:       r,
		isRunning:  false,
		transition: make(chan *ChangeStateEvent, 1),
		stopSignal: make(chan struct{}),
		done:       make(chan struct{}),
	}
}

func (c *Candidate) Run() {
	c.isRunning = true
	go c.run()
}

func (c *Candidate) run() {
	defer close(c.done)
	defer close(c.transition)
	c.electionTimer = time.NewTimer(c.raft.randomElectionTimeout())

	responses := c.sendVoteRequests()

	changeStateEvent := c.handleVoteResponse(responses)
	if changeStateEvent != nil {
		select {
		case c.transition <- changeStateEvent:
		default:
		}
	}
}

func (c *Candidate) IsRunning() bool {
	return c.isRunning
}

func (c *Candidate) sendVoteRequests() chan protocol.VoteResponse {
	lastLogEntry := c.raft.latestLogEntry()
	req := protocol.VoteRequest{
		CandidateID:  c.raft.serverID,
		Term:         c.raft.currentTerm,
		LastLogIndex: lastLogEntry.Index,
		LastLogTerm:  lastLogEntry.Term,
	}

	c.raft.log().Info(
		"asking for vote",
		zap.Int("Last_log_index", int(req.LastLogIndex)),
		zap.Int("last_log_term", int(req.LastLogTerm)),
	)
	peers := c.raft.peers
	responses := make(chan protocol.VoteResponse, len(peers))
	var wg sync.WaitGroup
	for _, peer := range peers {
		t := c.raft.transport
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := t.SendVote(peer.transport, req)
			if err != nil {
				return
			}
			responses <- resp
		}()
	}

	go func() {
		wg.Wait()
		close(responses)
	}()

	return responses
}

func (c *Candidate) handleVoteResponse(responses chan protocol.VoteResponse) *ChangeStateEvent {
	grantedCount := 1
	for {
		select {
		case resp, ok := <-responses:
			if !ok {
				c.raft.log().Info("failed to get the majority of votes")
				// Failed to get the majority of votes, so wait for the election timeout
				// before starting a new election, assigning responses to be nil so the
				// select can only be triggered by stopSignal or electionTimer.
				responses = nil
				continue
			}

			if resp.Term > c.raft.currentTerm {
				return &ChangeStateEvent{
					NextState: newFollower(c.raft),
					Term:      resp.Term,
				}
			}

			if resp.VoteGranted {
				grantedCount += 1
				majorityCnt := c.raft.majority()
				c.raft.log().Info("checking promote condition", zap.Int("granted_count", grantedCount), zap.Int("majority_count", majorityCnt))
				if grantedCount >= majorityCnt {
					return &ChangeStateEvent{
						NextState: newMaster(c.raft),
						Term:      c.raft.currentTerm,
						VotedFor:  c.raft.serverID,
					}
				}
			}
		case <-c.stopSignal:
			c.raft.log().Info("the candidate has received stop signal")
			return nil
		case <-c.electionTimer.C:
			c.raft.log().Info("candidate election timer timeout")
			return &ChangeStateEvent{
				NextState: newCandidate(c.raft),
				Term:      c.raft.currentTerm + 1,
				VotedFor:  c.raft.serverID,
			}
		}
	}
}

func (c *Candidate) HandleAppendEntries(request protocol.AppendEntriesRequest) (*ChangeStateEvent, protocol.AppendEntriesResponse, error) {
	lastLogEntry := c.raft.latestLogEntry()
	response := protocol.AppendEntriesResponse{
		Term:         c.raft.currentTerm,
		IsSucceeded:  false,
		LastLogIndex: lastLogEntry.Index,
		LastLogTerm:  lastLogEntry.Term,
	}
	if c.raft.currentTerm <= request.Term {
		nextState := newFollower(c.raft)
		return &ChangeStateEvent{
			NextState: nextState,
			Term:      request.Term,
		}, response, nil
	}

	return nil, response, nil
}

func (c *Candidate) HandleVote(request protocol.VoteRequest) (*ChangeStateEvent, protocol.VoteResponse, error) {
	if request.Term < c.raft.currentTerm {
		return nil, protocol.VoteResponse{
			Term:        c.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	if request.Term == c.raft.currentTerm {
		return nil, protocol.VoteResponse{
			Term:        c.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	if request.Term > c.raft.currentTerm {
		nextState := newFollower(c.raft)
		return &ChangeStateEvent{
			NextState: nextState,
			Term:      request.Term,
		}, protocol.VoteResponse{}, nil
	}

	return nil, protocol.VoteResponse{
		Term:        c.raft.currentTerm,
		VoteGranted: false,
	}, nil
}

func (c *Candidate) HandlePreVote(request protocol.PreVoteRequest) (*ChangeStateEvent, protocol.PreVoteResponse, error) {
	isNewTerm := c.raft.currentTerm < request.HypotheticalTerm

	latestLogEntry := c.raft.latestLogEntry()
	isLogUpToDate := latestLogEntry.Term < request.LastLogTerm ||
		(latestLogEntry.Term == request.LastLogTerm && latestLogEntry.Index <= request.LastLogIndex)

	return nil, protocol.PreVoteResponse{
		Term:    c.raft.currentTerm,
		Granted: isNewTerm && isLogUpToDate,
	}, nil
}

func (c *Candidate) HandleClientAppendEntry(request protocol.ClientAppendEntryRequest) (protocol.ClientAppendEntryResponse, error) {
	return protocol.ClientAppendEntryResponse{}, nil
}

func (c *Candidate) GetTransition() chan *ChangeStateEvent {
	return c.transition
}

func (c *Candidate) Stop() {
	close(c.stopSignal)
	<-c.done
	c.isRunning = false
}
