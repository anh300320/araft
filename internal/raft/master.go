package raft

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/anh300320/araft/internal/raft/protocol"
	"github.com/anh300320/araft/internal/raft/transport"
	"github.com/anh300320/araft/internal/raft/types"
	"go.uber.org/zap"
)

var ErrBroadcastTimeout = errors.New("timeout while broadcasting")

type Master struct {
	// Volatile states for leaders
	raft *Raft

	heartBeatTimer *time.Timer
	isRunning      bool

	transition chan *ChangeStateEvent
	stopSignal chan struct{}
	done       chan struct{}

	followers map[types.ServerID]FollowerInfo
}

func newMaster(r *Raft) *Master {
	followers := map[types.ServerID]FollowerInfo{}
	for _, peer := range r.peers {
		followers[peer.serverID] = FollowerInfo{
			serverID: peer.serverID,
			synced:   false,
		}
	}
	return &Master{
		raft:       r,
		isRunning:  false,
		transition: make(chan *ChangeStateEvent, 1),
		stopSignal: make(chan struct{}),
		done:       make(chan struct{}),
		followers:  followers,
	}
}

func (m *Master) Run() {
	m.isRunning = true
	go m.run()
}

func (m *Master) run() {
	defer close(m.transition)
	defer close(m.done)
	m.maintainHeartBeat()
}

func (m *Master) IsRunning() bool {
	return m.isRunning
}

func (m *Master) GetTransition() chan *ChangeStateEvent {
	return m.transition
}

func (m *Master) HandleAppendEntries(request protocol.AppendEntriesRequest) (*ChangeStateEvent, protocol.AppendEntriesResponse, error) {
	if request.Term > m.raft.currentTerm {
		nextState := newFollower(m.raft)
		return &ChangeStateEvent{
			NextState: nextState,
			Term:      request.Term,
		}, protocol.AppendEntriesResponse{}, nil
	}

	if request.Term == m.raft.currentTerm {
		m.raft.log().Fatal("detected another leader with the same term", zap.Int64("peer_node_id", int64(int(request.MasterID))))
	}

	return nil, protocol.AppendEntriesResponse{
		Term:        m.raft.currentTerm,
		IsSucceeded: false,
	}, nil
}

func (m *Master) HandleVote(request protocol.VoteRequest) (*ChangeStateEvent, protocol.VoteResponse, error) {
	if request.Term <= m.raft.currentTerm {
		return nil, protocol.VoteResponse{
			Term:        m.raft.currentTerm,
			VoteGranted: false,
		}, nil
	}

	// Reaching here means the Candidate's term is greater than self term.
	nextState := newFollower(m.raft)
	return &ChangeStateEvent{
		NextState: nextState,
		Term:      request.Term,
	}, protocol.VoteResponse{}, nil
}

func (m *Master) HandlePreVote(request protocol.PreVoteRequest) (*ChangeStateEvent, protocol.PreVoteResponse, error) {
	return nil, protocol.PreVoteResponse{
		Term:    m.raft.currentTerm,
		Granted: false,
	}, nil
}

func (m *Master) maintainHeartBeat() {
	heartBeatInterval := m.raft.randomElectionTimeout() / 3
	m.heartBeatTimer = time.NewTimer(0) // Set to 0 so the heart beat will be fired immediately
	defer m.heartBeatTimer.Stop()

	var broadcastResultChan chan broadcastResult

	for {
		select {
		case <-m.heartBeatTimer.C:
			m.heartBeatTimer.Reset(heartBeatInterval)
			broadcastResultChan = m.broadcastHeartBeat()
		case r, ok := <-broadcastResultChan:
			if !ok {
				broadcastResultChan = nil // A nil channel never select
				continue
			}
			if r.err != nil {
				continue
			}
			m.handleHeartBeatResponse(r.resp)
		case <-m.stopSignal:
			return
		}
	}
}

func (m *Master) handleHeartBeatResponse(response protocol.AppendEntriesResponse) {
	if response.Term > m.raft.currentTerm {
		nextState := newFollower(m.raft)
		changeStateEvent := &ChangeStateEvent{
			NextState: nextState,
			Term:      response.Term,
		}
		select {
		case m.transition <- changeStateEvent:
		default:
		}
	}
}

type broadcastResult struct {
	followerID types.ServerID
	resp       protocol.AppendEntriesResponse
	err        error
}

func (m *Master) broadcastHeartBeat() chan broadcastResult {
	peers := m.raft.peers
	t := m.raft.transport
	req := protocol.AppendEntriesRequest{
		Term:              m.raft.currentTerm,
		MasterID:          m.raft.serverID,
		PrevLogIndex:      0, // TODO
		PrevLogTerm:       0, // TODO
		LeaderCommitIndex: m.raft.commitIndex,
		LogEntry:          make([]types.LogEntry, 0),
	}
	broadcastResultChan := make(chan broadcastResult, len(m.raft.peers))
	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			peerTransport := peer.transport
			resp, err := t.SendAppendEntries(peerTransport, req)
			if err != nil {
				m.raft.log().Error("failed to send heartbeat", zap.String("address", peerTransport.GetAddress()), zap.Error(err))
			}
			broadcastResultChan <- broadcastResult{
				followerID: peer.serverID,
				resp:       resp,
				err:        err,
			}
		}()
	}

	go func() {
		wg.Wait()
		close(broadcastResultChan)
	}()
	return broadcastResultChan
}

func (m *Master) HandleClientAppendEntry(request protocol.ClientAppendEntryRequest) (protocol.ClientAppendEntryResponse, error) {
	logEntry, err := m.raft.appendLogEntry(request.Data)
	if err != nil {
		return protocol.ClientAppendEntryResponse{}, err
	}
	broadcastResultChan := m.broadcastClientAppendEntry(logEntry)
	timeoutTimer := time.NewTimer(time.Duration(500 * time.Millisecond)) // TODO: put the timeout in setting
	defer timeoutTimer.Stop()

	receivedCount := 0
	grantedCount := 1
	for receivedCount < len(m.followers) && grantedCount >= m.raft.majority() {
		select {
		case broadcastResult := <-broadcastResultChan:
			receivedCount += 1
			if broadcastResult.err != nil {
				m.raft.log().Error("failed to broadcast new entry to follower", zap.Int("followerID", int(broadcastResult.followerID)))
				continue
			}
			m.handleAppendEntriesResponse(broadcastResult.followerID, broadcastResult.resp)
			grantedCount += 1
		case <-timeoutTimer.C:
			return protocol.ClientAppendEntryResponse{
				IsSucceeded: false,
			}, ErrBroadcastTimeout
		}
	}
	return protocol.ClientAppendEntryResponse{
		IsSucceeded: true,
	}, nil
}

func (m *Master) Stop() {
	close(m.stopSignal)
	<-m.done
	m.isRunning = false
}

type FollowerInfo struct {
	serverID     types.ServerID
	synced       bool
	lastLogIndex types.LogIndex
	lastLogTerm  types.Term
}

func (m *Master) broadcastClientAppendEntry(logEntry types.LogEntry) chan broadcastResult {
	peers := m.raft.peers
	resultChan := make(chan broadcastResult, len(peers))
	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := m.appendEntries(peer, logEntry)
			if err != nil {
				m.raft.log().Error(
					"failed to replicate log to peer = %d, err = %w",
					zap.Int32("follower_id", peer.serverID),
					zap.Error(err),
				)
			}
			resultChan <- broadcastResult{
				followerID: peer.serverID,
				resp:       resp,
				err:        err,
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	return resultChan
}

func (m *Master) appendEntries(peer Peer, clientNewLogEntry types.LogEntry) (protocol.AppendEntriesResponse, error) {
	followerInfo := m.followers[peer.serverID]
	followerTransport := peer.transport

	// Sync the logs of the follower with the current master.
	if !followerInfo.synced {
		err := m.syncLogWithFollower(followerTransport, followerInfo)
		if err != nil {
			return protocol.AppendEntriesResponse{}, err
		}
	}

	// Replicate logs.
	logEntries, err := m.raft.logEntriesStartAt(followerInfo.lastLogIndex+1, int(clientNewLogEntry.Index-followerInfo.lastLogIndex))
	if err != nil {
		return protocol.AppendEntriesResponse{}, err
	}
	req := protocol.AppendEntriesRequest{
		Term:              m.raft.currentTerm,
		MasterID:          m.raft.serverID,
		PrevLogIndex:      followerInfo.lastLogIndex,
		PrevLogTerm:       followerInfo.lastLogTerm,
		LeaderCommitIndex: m.raft.commitIndex,
		LogEntry:          logEntries,
	}

	masterTransport := m.raft.transport
	resp, err := masterTransport.SendAppendEntries(followerTransport, req)
	if err != nil {
		return protocol.AppendEntriesResponse{}, err
	}
	return resp, nil
}

func (m *Master) handleAppendEntriesResponse(followerID types.ServerID, resp protocol.AppendEntriesResponse) {
	followerInfo := m.followers[followerID]
	followerInfo.lastLogIndex = resp.LastLogIndex
	followerInfo.lastLogTerm = resp.LastLogTerm
	m.followers[followerID] = followerInfo
}

type syncLogResult struct {
	isSynced bool
	nextReq  protocol.AppendEntriesRequest
}

func (m *Master) syncLogWithFollower(followerTransport transport.Transport, followerInfo FollowerInfo) error {
	masterTransport := m.raft.transport
	nextReq := protocol.AppendEntriesRequest{
		Term:              m.raft.currentTerm,
		MasterID:          m.raft.serverID,
		PrevLogIndex:      followerInfo.lastLogIndex,
		PrevLogTerm:       followerInfo.lastLogTerm,
		LeaderCommitIndex: m.raft.commitIndex,
		LogEntry:          []types.LogEntry{},
	}
	syncResult := syncLogResult{
		isSynced: false,
		nextReq:  nextReq,
	}
	for !syncResult.isSynced {
		resp, err := masterTransport.SendAppendEntries(followerTransport, syncResult.nextReq)
		if err != nil {
			return fmt.Errorf("failed to send append entries request to sync log %w", err)
		}
		if resp.LastLogIndex >= syncResult.nextReq.PrevLogIndex {
			return fmt.Errorf("LastLogIndex from response is invalid, followerId=%d, resp.LastLogIndex=%d, req.LastLogIndex=%d", followerInfo.serverID, resp.LastLogIndex, syncResult.nextReq.PrevLogIndex)
		}
		syncResult, err = m.determineNextAppendEntriesRequest(resp)
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *Master) determineNextAppendEntriesRequest(resp protocol.AppendEntriesResponse) (syncLogResult, error) {
	logEntries, err := m.raft.logEntriesStartAt(resp.LastLogIndex, 1)
	if err != nil {
		return syncLogResult{}, err
	}
	if len(logEntries) == 1 && logEntries[0].Term == resp.Term {
		return syncLogResult{
			isSynced: true,
		}, nil
	}

	if len(logEntries) == 0 {
		logEntries, err := m.raft.logEntriesStartAt(m.raft.commitIndex, 1)
		if err != nil {
			return syncLogResult{}, err
		}
		nextReq := protocol.AppendEntriesRequest{
			Term:              m.raft.currentTerm,
			MasterID:          m.raft.serverID,
			PrevLogIndex:      resp.LastLogIndex,
			PrevLogTerm:       resp.LastLogTerm,
			LeaderCommitIndex: m.raft.commitIndex,
			LogEntry:          logEntries,
		}
		return syncLogResult{
			isSynced: false,
			nextReq:  nextReq,
		}, nil
	}

	// Reach here means len(logEntries) == 1 and logEntries[0].Term != resp.Term
	nextReq := protocol.AppendEntriesRequest{
		Term:              m.raft.currentTerm,
		MasterID:          m.raft.serverID,
		PrevLogIndex:      resp.LastLogIndex,
		PrevLogTerm:       resp.LastLogTerm,
		LeaderCommitIndex: m.raft.commitIndex,
		LogEntry:          logEntries,
	}
	return syncLogResult{
		isSynced: false,
		nextReq:  nextReq,
	}, nil
}
