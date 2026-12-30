package raft

import (
	"fmt"
	"math/rand"
	"reflect"
	"time"

	"github.com/anh300320/araft/internal/raft/protocol"
	"github.com/anh300320/araft/internal/raft/storage"
	"github.com/anh300320/araft/internal/raft/transport"
	"github.com/anh300320/araft/internal/raft/types"
	"go.uber.org/zap"
)

// Config is what a Raft node needs to start. The caller builds the transport
// and the stores, so this package doesn't depend on config files or file paths.
type Config struct {
	ServerID              types.ServerID
	ElectionTimeoutBaseMs int

	Transport transport.Transport
	Peers     []Peer

	StateStore storage.StateStore
	// LogStore is optional for now: cmd/server doesn't create one yet.
	LogStore storage.LogStore
}

type Raft struct {
	serverID types.ServerID

	currentTerm types.Term
	votedFor    types.ServerID
	logs        []types.LogEntry

	// Volatile states
	commitIndex types.LogIndex
	lastApplied types.LogIndex

	state  State
	logger *zap.Logger

	transport transport.Transport
	peers     []Peer
	// Volatile states for leaders
	//nextIndex  []LogIndex
	//matchIndex []LogIndex

	stateStore storage.StateStore
	logStore   storage.LogStore

	baseElectionTimoutMs int
}

// NewRaftNode loads the saved term and vote from cfg.StateStore and returns a
// node that starts as a Follower when Run is called.
func NewRaftNode(logger *zap.Logger, cfg Config) (*Raft, error) {
	nodeState, err := cfg.StateStore.GetState()
	if err != nil {
		return nil, fmt.Errorf("failed to load node state: %w", err)
	}
	r := &Raft{
		serverID:    cfg.ServerID,
		currentTerm: nodeState.Term,
		votedFor:    nodeState.VotedFor,
		logs:        []types.LogEntry{},
		commitIndex: 0,
		lastApplied: 0,
		logger: logger.With(
			zap.Int32("node_id", cfg.ServerID),
		),
		transport:            cfg.Transport,
		peers:                cfg.Peers,
		stateStore:           cfg.StateStore,
		logStore:             cfg.LogStore,
		baseElectionTimoutMs: cfg.ElectionTimeoutBaseMs,
	}
	r.updateState(newFollower(r))
	return r, nil
}

func (r *Raft) randomElectionTimeout() time.Duration {
	return time.Duration(r.baseElectionTimoutMs+rand.Intn(500)) * time.Millisecond
}

// majority returns how many votes are needed out of the whole cluster (peers + self).
func (r *Raft) majority() int {
	return (len(r.peers)+1)/2 + 1
}

func (r *Raft) Run() {
	eventChan, err := r.transport.StartListening()
	if err != nil {
		r.log().Fatal("failed to start listening to messages")
		panic(err) // TODO check?
	}
	defer close(eventChan)

	if !r.state.IsRunning() {
		r.state.Run()
	}

	for {
		select {
		case nextState := <-r.state.GetTransition():
			r.handleChangeState(nextState)
		case event, ok := <-eventChan:
			if !ok {
				panic("the event channel has been closed unexpectedly")
			}
			err := r.handleMessage(event)
			if err != nil {
				r.log().Error("failed to handle event", zap.Error(err))
			}
		}
	}
}

func (r *Raft) latestLogEntry() types.LogEntry {
	if len(r.logs) == 0 {
		return types.LogEntry{ // TODO: ?
			Index: 0,
			Term:  0,
		}
	}
	return r.logs[len(r.logs)-1]
}

func (r *Raft) setVotedFor(candidateID types.ServerID) error {
	if !r.canVoteFor(candidateID) {
		return fmt.Errorf("failed to assign vote, already voted for %d", r.votedFor)
	}
	r.votedFor = candidateID
	return r.flushState()
}

func (r *Raft) canVoteFor(candidateID types.ServerID) bool {
	return r.votedFor == 0 || r.votedFor == candidateID
}

func (r *Raft) updateState(nextState State) error {
	t := reflect.TypeOf(nextState).Elem()
	r.log().Info("updating states to", zap.String("next_state:", t.Name()))
	if r.state != nil {
		r.state.Stop()
	}
	r.state = nextState
	return nil
}

func (r *Raft) handleChangeState(c *ChangeStateEvent) error {
	if r.currentTerm > c.Term {
		return fmt.Errorf(
			"failed to assign new term, the new term should be greater than or equal to the current term. currentTerm: %d, newTerm: %d",
			r.currentTerm, c.Term,
		)
	}

	err := r.updateState(c.NextState)
	if err != nil {
		return err
	}

	if r.currentTerm == c.Term {
		if r.canVoteFor(r.votedFor) {
			c.VotedFor = r.votedFor
		}
	}

	if r.currentTerm < c.Term {
		r.currentTerm = c.Term
		r.votedFor = c.VotedFor
	}

	if err := r.flushState(); err != nil {
		r.logger.Fatal("failed to flush node's state", zap.Error(err))
		return err
	}

	r.state.Run()
	return nil
}

func (r *Raft) flushState() error {
	persistentState := storage.NodeState{
		Term:     r.currentTerm,
		VotedFor: r.votedFor,
	}
	return r.stateStore.UpdateState(persistentState)
}

func (r *Raft) appendLogEntry(logData types.LogData) (types.LogEntry, error) {
	logEntry := types.LogEntry{
		Index: r.lastApplied,
		Term:  r.currentTerm,
		Data:  logData,
	}
	return r.logStore.AppendEntry(logEntry)
}

func (r *Raft) handleMessage(msg protocol.EventMessage) error {
	switch msg.Event {
	case protocol.EventAppendEntries:
		appendEntriesRequest := msg.Body.(protocol.AppendEntriesRequest)
		nextState, resp, err := r.state.HandleAppendEntries(appendEntriesRequest)
		for nextState != nil {
			r.handleChangeState(nextState)
			nextState, resp, err = r.state.HandleAppendEntries(appendEntriesRequest)
		}
		if err != nil {
			r.log().Error("failed to handle heartbeat message")
			return err
		}
		msg.ResponseChan <- resp

	case protocol.EventPreVote:
		prevVoteRequest := msg.Body.(protocol.PreVoteRequest)
		nextState, resp, err := r.state.HandlePreVote(prevVoteRequest)
		for nextState != nil {
			r.handleChangeState(nextState)
			nextState, resp, err = r.state.HandlePreVote(prevVoteRequest)
		}
		if err != nil {
			r.log().Error("failed tp handle prevote message")
			return err
		}
		msg.ResponseChan <- resp

	case protocol.EventVote:
		voteRequest := msg.Body.(protocol.VoteRequest)
		nextState, resp, err := r.state.HandleVote(voteRequest)
		for nextState != nil {
			r.handleChangeState(nextState)
			nextState, resp, err = r.state.HandleVote(voteRequest)
		}
		if err != nil {
			r.log().Error("failed to handle vote message")
			return err
		}
		msg.ResponseChan <- resp

	case protocol.EventClientAppendEntry:
		req := msg.Body.(protocol.ClientAppendEntryRequest)
		resp, err := r.state.HandleClientAppendEntry(req)
		if err != nil {
			r.log().Error("failed to handle client append entry") // TODO add err Info
			return err
		}
		msg.ResponseChan <- resp
	}
	return nil
}

func (r *Raft) logEntriesStartAt(logIndex types.LogIndex, limit int) ([]types.LogEntry, error) {
	return r.logStore.GetLogEntriesStartAt(logIndex, limit)
}

func (r *Raft) log() *zap.Logger {
	return r.logger.With(
		zap.Int("current_term", int(r.currentTerm)),
	)
}

type Peer struct {
	serverID  types.ServerID
	transport transport.Transport
}

func NewPeer(serverID types.ServerID, t transport.Transport) Peer {
	return Peer{serverID: serverID, transport: t}
}
