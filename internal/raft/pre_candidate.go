package raft

import (
	"sync"
	"time"

	"github.com/anh300320/araft/internal/raft/protocol"
	"github.com/anh300320/araft/internal/raft/types"
	"go.uber.org/zap"
)

type PreCandidate struct {
	raft *Raft

	isRunning bool

	transition chan *ChangeStateEvent
	stopSignal chan struct{}
	done       chan struct{}
}

func newPreCandidate(r *Raft) *PreCandidate {
	return &PreCandidate{
		raft:       r,
		isRunning:  false,
		transition: make(chan *ChangeStateEvent, 1),
		stopSignal: make(chan struct{}),
		done:       make(chan struct{}),
	}
}

func (p *PreCandidate) Run() {
	p.isRunning = true
	go p.run()
}

func (p *PreCandidate) run() {
	defer close(p.done)
	defer close(p.transition)

	p.raft.log().Info("pre-candidate running...")
	responses := p.sendPreVoteRequests()
	if stateChangeEvent := p.handlePreVoteResponses(responses); stateChangeEvent != nil {
		select {
		case p.transition <- stateChangeEvent:
		default:
		}
	}
}

func (p *PreCandidate) IsRunning() bool {
	return p.isRunning
}

func (p *PreCandidate) GetTransition() chan *ChangeStateEvent {
	return p.transition
}

func (p *PreCandidate) sendPreVoteRequests() chan protocol.PreVoteResponse {
	lastLogEntry := p.raft.latestLogEntry()
	responses := make(chan protocol.PreVoteResponse, len(p.raft.peers))
	var wg sync.WaitGroup
	for _, peer := range p.raft.peers {
		request := protocol.PreVoteRequest{
			HypotheticalTerm: p.getHypotheticalTerm(),
			LastLogIndex:     lastLogEntry.Index,
			LastLogTerm:      lastLogEntry.Term,
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := p.raft.transport
			peerTransport := peer.transport
			response, err := t.SendPreVote(peerTransport, request)
			if err != nil {
				p.raft.log().Error(
					"failed to send pre-vote request to",
					zap.String("address", peerTransport.GetAddress()),
					zap.Error(err),
				)
			} else {
				responses <- response
			}
		}()
	}

	go func() {
		wg.Wait()
		close(responses)
		p.raft.log().Info("responses channel closed")
	}()

	return responses
}

func (p *PreCandidate) handlePreVoteResponses(responses chan protocol.PreVoteResponse) *ChangeStateEvent {
	successCount := 1
	electionTimer := time.NewTimer(p.raft.randomElectionTimeout())

	for {
		select {
		case resp, ok := <-responses:
			p.raft.log().Info("reponses channel status", zap.Bool("status", ok))

			if resp.Term > p.raft.currentTerm {
				// Step down to be follower
				return &ChangeStateEvent{
					NextState: newFollower(p.raft),
					Term:      resp.Term,
				}
			}

			if resp.Granted {
				successCount += 1
				if successCount >= p.raft.majority() {
					return &ChangeStateEvent{
						NextState: newCandidate(p.raft),
						Term:      p.getHypotheticalTerm(),
						VotedFor:  p.raft.serverID,
					}
				}
			}
			if !ok {
				return &ChangeStateEvent{
					NextState: newFollower(p.raft),
					Term:      p.raft.currentTerm,
				}
			}
		case <-p.stopSignal:
			return nil
		case <-electionTimer.C:
			return &ChangeStateEvent{
				NextState: newFollower(p.raft),
				Term:      p.raft.currentTerm,
			}
		}
	}
}

func (p *PreCandidate) HandleAppendEntries(request protocol.AppendEntriesRequest) (*ChangeStateEvent, protocol.AppendEntriesResponse, error) {
	lastLogEntry := p.raft.latestLogEntry()
	response := protocol.AppendEntriesResponse{
		Term:         p.raft.currentTerm,
		IsSucceeded:  false,
		LastLogIndex: lastLogEntry.Index,
		LastLogTerm:  lastLogEntry.Term,
	}
	if p.raft.currentTerm <= request.Term {
		return &ChangeStateEvent{
			NextState: newFollower(p.raft),
			Term:      request.Term,
		}, response, nil
	}

	return nil, response, nil
}

func (p *PreCandidate) HandleVote(request protocol.VoteRequest) (*ChangeStateEvent, protocol.VoteResponse, error) {
	if request.Term < p.raft.currentTerm {
		return nil, protocol.VoteResponse{
			Term:        p.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	// Revert to follower if the Candidate's term > self term.
	if request.Term > p.raft.currentTerm {
		nextState := newFollower(p.raft)
		return &ChangeStateEvent{
			NextState: nextState,
			Term:      request.Term,
		}, protocol.VoteResponse{}, nil
	}

	latestLogEntry := p.raft.latestLogEntry()
	isLogUpToDate := latestLogEntry.Term < request.LastLogTerm ||
		(latestLogEntry.Term == request.LastLogTerm && latestLogEntry.Index <= request.LastLogIndex)
	if request.Term == p.raft.currentTerm {
		if isLogUpToDate && p.raft.canVoteFor(request.CandidateID) {
			err := p.raft.setVotedFor(request.CandidateID)
			if err != nil {
				return nil, protocol.VoteResponse{Term: p.raft.currentTerm, VoteGranted: false}, err
			}
			return nil, protocol.VoteResponse{Term: p.raft.currentTerm, VoteGranted: true}, nil
		}
	}

	return nil, protocol.VoteResponse{
		Term:        p.raft.currentTerm,
		VoteGranted: false,
	}, nil
}

func (p *PreCandidate) HandlePreVote(request protocol.PreVoteRequest) (*ChangeStateEvent, protocol.PreVoteResponse, error) {
	isGreaterTerm := request.HypotheticalTerm > p.raft.currentTerm

	latestLogEntry := p.raft.latestLogEntry()
	isLogUpToDate := latestLogEntry.Term < request.LastLogTerm ||
		(latestLogEntry.Term == request.LastLogTerm && latestLogEntry.Index <= request.LastLogIndex)

	return nil, protocol.PreVoteResponse{
		Term:    p.raft.currentTerm,
		Granted: isGreaterTerm && isLogUpToDate,
	}, nil
}

func (p *PreCandidate) HandleClientAppendEntry(request protocol.ClientAppendEntryRequest) (protocol.ClientAppendEntryResponse, error) {
	return protocol.ClientAppendEntryResponse{}, nil
}

func (p *PreCandidate) getHypotheticalTerm() types.Term {
	return p.raft.currentTerm + 1
}

func (p *PreCandidate) Stop() {
	p.raft.log().Info("send stop signal to pre-candidate")
	close(p.stopSignal)
	<-p.done
	p.raft.log().Info("pre-candidate stopped successfully")
	p.isRunning = false
}
