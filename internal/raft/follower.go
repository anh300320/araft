package raft

import (
	"time"

	"github.com/anh300320/araft/internal/raft/protocol"
	"go.uber.org/zap"
)

type Follower struct {
	raft *Raft

	timer     *time.Timer
	isRunning bool

	transition      chan *ChangeStateEvent
	timerResetEvent chan struct{}
	stopSignal      chan struct{}
	done            chan struct{}
}

func newFollower(r *Raft) *Follower {
	return &Follower{
		raft:            r,
		isRunning:       false,
		transition:      make(chan *ChangeStateEvent, 1),
		timerResetEvent: make(chan struct{}, 1),
		stopSignal:      make(chan struct{}),
		done:            make(chan struct{}),
	}
}

func (f *Follower) Run() {
	f.isRunning = true
	go f.run()
}

func (f *Follower) run() {
	defer close(f.timerResetEvent)
	defer close(f.transition)
	defer close(f.done)
	defer func() {
		f.isRunning = false
	}()
	f.isRunning = true
	f.raft.log().Info("follower running...")
	f.monitorHeartBeat()
	f.raft.log().Info("follower stopped...")
}

func (f *Follower) IsRunning() bool {
	return f.isRunning
}

func (f *Follower) GetTransition() chan *ChangeStateEvent {
	return f.transition
}

func (f *Follower) monitorHeartBeat() {
	f.timer = time.NewTimer(f.raft.randomElectionTimeout())
	defer f.timer.Stop()
	for {
		select {
		case <-f.stopSignal:
			return
		case <-f.timer.C:
			f.startElection()
		case <-f.timerResetEvent:
			f.resetElectionTimer()
		}
	}
}

func (f *Follower) startElection() {
	nextState := newPreCandidate(f.raft)
	changeStateEvent := &ChangeStateEvent{
		NextState: nextState,
		Term:      f.raft.currentTerm,
	}
	select {
	case f.transition <- changeStateEvent:
	default:
	}
}

func (f *Follower) HandleAppendEntries(request protocol.AppendEntriesRequest) (*ChangeStateEvent, protocol.AppendEntriesResponse, error) {
	select {
	case f.timerResetEvent <- struct{}{}:
	default:
	}
	lastLogEntry := f.raft.latestLogEntry()
	response := protocol.AppendEntriesResponse{
		IsSucceeded:  false,
		Term:         f.raft.currentTerm,
		LastLogIndex: lastLogEntry.Index,
		LastLogTerm:  lastLogEntry.Term,
	}
	if f.raft.currentTerm < request.Term {
		return &ChangeStateEvent{
			NextState: newFollower(f.raft),
			Term:      request.Term,
		}, response, nil
	}

	if f.raft.currentTerm > request.Term {
		return nil, response, nil
	}

	response.IsSucceeded = true
	return nil, response, nil
}

func (f *Follower) HandleVote(request protocol.VoteRequest) (*ChangeStateEvent, protocol.VoteResponse, error) {
	f.raft.log().Info(
		"handling vote request", zap.Int32("request_term", request.Term),
		zap.Int("candidate_id", int(request.CandidateID)),
		zap.Int("current_term", int(f.raft.currentTerm)),
	)
	if request.Term < f.raft.currentTerm {
		return nil, protocol.VoteResponse{
			Term:        f.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	if request.Term > f.raft.currentTerm {
		return &ChangeStateEvent{
			Term:      request.Term,
			NextState: newFollower(f.raft),
		}, protocol.VoteResponse{}, nil
	}

	if !f.raft.canVoteFor(request.CandidateID) {
		return nil, protocol.VoteResponse{
			Term:        f.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	latestLogEntry := f.raft.latestLogEntry()
	isLogUpToDate := latestLogEntry.Term < request.LastLogTerm ||
		(latestLogEntry.Term == request.LastLogTerm && latestLogEntry.Index <= request.LastLogIndex)

	if isLogUpToDate {
		err := f.raft.setVotedFor(request.CandidateID)
		if err != nil {
			f.raft.log().Error("failed to set voted for", zap.Int("candidate_id", int(request.CandidateID)), zap.Error(err))
			return nil, protocol.VoteResponse{
				Term:        f.raft.currentTerm,
				VoteGranted: false,
			}, err
		}

		select {
		case f.timerResetEvent <- struct{}{}:
		default:
		}

		f.raft.log().Info("grant vote for candidate", zap.Int("candidate_id", int(request.CandidateID)), zap.Error(err))
		return nil, protocol.VoteResponse{
			Term:        f.raft.currentTerm,
			VoteGranted: true,
		}, nil
	}

	f.raft.log().Info("refuse to grant vote for candidate", zap.Int("candidate_id", int(request.CandidateID)))
	return nil, protocol.VoteResponse{
		Term:        f.raft.currentTerm,
		VoteGranted: false,
	}, nil
}

func (f *Follower) HandlePreVote(request protocol.PreVoteRequest) (*ChangeStateEvent, protocol.PreVoteResponse, error) {

	isNewTerm := f.raft.currentTerm < request.HypotheticalTerm

	latestLogEntry := f.raft.latestLogEntry()
	isLogUpToDate := latestLogEntry.Term < request.LastLogTerm ||
		(latestLogEntry.Term == request.LastLogTerm && latestLogEntry.Index <= request.LastLogIndex)

	return nil, protocol.PreVoteResponse{
		Term:    f.raft.currentTerm,
		Granted: isNewTerm && isLogUpToDate,
	}, nil
}

func (f *Follower) HandleClientAppendEntry(request protocol.ClientAppendEntryRequest) (protocol.ClientAppendEntryResponse, error) {
	return protocol.ClientAppendEntryResponse{}, nil
}

func (f *Follower) resetElectionTimer() {
	timeout := f.raft.randomElectionTimeout()
	f.raft.log().Info("Resetting election timer", zap.Int("timeout_ms", int(timeout.Milliseconds())))
	f.timer.Reset(timeout)
}

func (f *Follower) Stop() {
	close(f.stopSignal)
	<-f.done
	f.isRunning = false
}
