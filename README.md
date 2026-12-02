# araft — a simple Raft implementation in Go

`araft` is a small implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf), written **for learning**. It is not production-ready.

Each node is one process. Nodes talk to each other over plain HTTP + JSON and save their state to local files. The leader election design is in place: Pre-Vote → Vote → Master, plus heartbeats. **Log replication and applying entries to a state machine are not finished yet** (see [Status & roadmap](#status--roadmap)).

> Terminology: this codebase calls the leader the **Master**.

---

## Features

| Area | Status |
| --- | --- |
| Follower / Pre-Candidate / Candidate / Master state machine | ✅ Implemented |
| Randomized election timeout | ✅ Implemented |
| Pre-Vote phase (§9.6 of the Raft thesis) to avoid term inflation | ✅ Implemented |
| RequestVote with the "log is at least as up-to-date" check | ✅ Implemented |
| Heartbeats (empty AppendEntries) from the Master every `timeout / 3` | ✅ Implemented |
| Step down when a higher term is seen (in RPCs or heartbeat replies) | ✅ Implemented |
| Saving `currentTerm` / `votedFor` (atomic write via temp file + rename) | ✅ Implemented |
| File-based log storage (`index\|term\|data` per line, append only) | 🚧 Implemented and tested, but not connected to the node |
| Client write endpoint (`POST /user_entries`) on the Master | 🚧 Partial |
| Log replication: Master-side follower sync (`syncLogWithFollower`) | 🚧 Partial |
| Log replication: Follower-side consistency check and conflict truncation | ❌ Not done yet |
| Commit index advancement | ❌ Not done yet |
| Applying committed entries to a state machine | ❌ Not done yet |
| Log compaction / snapshots, membership changes | ❌ Not planned yet |

---

## Project layout

```
.
├── cmd/server/main.go           # Entry point: loads config, builds transport/storage/peers, runs the node
├── config/
│   ├── config.yaml.example      # Template for your own config
│   └── examples/node{1,2,3}.yaml# Ready-to-run 3-node local cluster
├── scripts/run-cluster.sh       # Builds and starts the 3 example nodes
├── internal/
│   ├── config/                  # YAML config loading
│   └── raft/
│       ├── raft.go              # Raft node: Config, state, event loop, message dispatch
│       ├── state.go             # State interface + ChangeStateEvent
│       ├── follower.go          # Election timer, grants votes, accepts heartbeats
│       ├── pre_candidate.go     # Pre-Vote round before starting a real election
│       ├── candidate.go         # RequestVote round, becomes Master on majority
│       ├── master.go            # Heartbeats, client writes, log sync (WIP)
│       ├── types/               # Shared types: Term, LogIndex, ServerID, LogEntry
│       ├── protocol/            # RPC message types (Vote, PreVote, AppendEntries, ClientAppendEntry)
│       ├── transport/           # HTTP transport (server + client)
│       └── storage/             # StateStore (JSON file) and LogStore (pipe-separated file)
└── data/                        # Runtime data per node (git-ignored)
```

The roles (Follower, Pre-Candidate, Candidate, Master) live in the `raft` package itself, so they can use the node's private fields directly. Callers only need `raft.Config`, `raft.NewRaftNode`, `raft.NewPeer` and `Raft.Run`. `cmd/server` creates the transport and stores and passes them in, so the `raft` package doesn't read config files or know file paths.

---

## Architecture

### Event loop

Each node runs a single event loop in `Raft.Run()` (`internal/raft/raft.go`). It waits on two channels:

1. **Incoming RPCs.** The HTTP transport turns each request into a `protocol.EventMessage` and pushes it onto a channel. The loop passes it to the handler of the current state (`HandleAppendEntries`, `HandleVote`, `HandlePreVote`, `HandleClientAppendEntry`). The reply goes back through a per-request response channel.
2. **State transitions.** Every state runs its own goroutine, for example the follower's election timer, the candidate's vote collection, or the master's heartbeat loop. When a state decides the node should change role, it sends a `ChangeStateEvent{NextState, Term, VotedFor}` on its transition channel.

An RPC handler can also return a `ChangeStateEvent`, for example when it sees a higher term. The loop then makes the transition and **replays the same request against the new state**. That way the reply always comes from the correct role.

`handleChangeState` stops the old state (`Stop()` signals it and waits for it to finish), updates `currentTerm` / `votedFor`, starts the new state, and saves the node state to disk.

### State transitions

```
                 election timeout
   ┌──────────┐ ─────────────────▶ ┌───────────────┐
   │ Follower │                    │ Pre-Candidate │
   └──────────┘ ◀───────────────── └───────────────┘
      ▲   ▲        pre-vote lost          │ pre-vote majority
      │   │                               ▼ (term + 1)
      │   │  higher term /         ┌───────────┐ ── timeout / lost ──┐
      │   └──── AppendEntries ──── │ Candidate │ ◀───── (term + 1) ──┘
      │                            └───────────┘
      │                                   │ vote majority
      │        higher term seen           ▼
      └─────────────────────────── ┌──────────┐
                                   │  Master  │
                                   └──────────┘
```

- **Follower**: starts a randomized election timer (`election_timeout_base_ms + rand(0..500ms)`). The timer is reset whenever an AppendEntries arrives or the node grants a vote. When it fires, the node becomes a Pre-Candidate.
- **Pre-Candidate**: sends `PreVote` with `term + 1` but **does not** increase its own term. Peers grant the pre-vote if that term is newer than theirs and the candidate's log is at least as up to date as their own. With a majority, the node becomes a Candidate at `term + 1`. Otherwise it goes back to Follower.
- **Candidate**: votes for itself and sends `RequestVote`. With a majority, it becomes Master. On timeout or failure, it starts another election at `term + 1`.
- **Master**: sends empty AppendEntries (heartbeats) to all peers every `electionTimeout / 3`. It steps down if a reply carries a higher term, and accepts client writes.

### RPC endpoints (HTTP, JSON bodies)

| Method | Path | Message | Purpose |
| --- | --- | --- | --- |
| `POST` | `/prevotes` | `PreVoteRequest` → `PreVoteResponse` | Pre-Vote phase |
| `POST` | `/votes` | `VoteRequest` → `VoteResponse` | RequestVote |
| `POST` | `/entries` | `AppendEntriesRequest` → `AppendEntriesResponse` | Heartbeat / log replication |
| `POST` | `/user_entries` | `ClientAppendEntryRequest` → `ClientAppendEntryResponse` | Client write (Master only) |
| `GET` | `/health` | – | Health check |

All message types are defined in `internal/raft/protocol/message.go`.

### Persistence

- **Node state**: saved to the path from `data_path_template`, where `%d` is replaced by the node ID (e.g. `./data/node-1/state.json`). The file holds `{"term": 5, "voted_for": 1}` and is written atomically: first to a temp file, then renamed into place.
- **Log entries**: `storage.LogFile` stores one entry per line as `index|term|data`, for example `1|5|hello`. New entries are appended, and the next index is found by reading the last line backwards from the end of the file. This storage is unit-tested but **not yet created by `cmd/server`** (`raft.Config.LogStore` is left empty), so a running node doesn't store any log entries.

---

## Getting started

### Requirements

- Go **1.23+**

### Run a local 3-node cluster

```bash
./scripts/run-cluster.sh
```

This builds `bin/araft` and starts the three nodes from `config/examples/` on ports 8081–8083, writing logs to `logs/node{1,2,3}.log`. Ctrl-C stops all of them.

The logs are JSON lines from `zap`. To follow the elections and check that a node is up:

```bash
# Every role change, on every node
grep -h '"updating states to"' logs/*.log

# Health check
curl http://127.0.0.1:8081/health
```

To run a node by hand instead:

```bash
go run ./cmd/server -config config/examples/node1.yaml
```

### Custom configs

`config/*.yaml` is git-ignored, so you can copy `config/config.yaml.example` to e.g. `config/config.node1.yaml` and edit it without committing it. Each node's `node_id` and `port` describe **that** node, and `peers` lists the **other** nodes:

```yaml
node_id: 1
hostname: 127.0.0.1
port: 8081
election_timeout_base_ms: 3000         # base timeout; a random 0–500ms is added
data_path_template: ./data/node-%d/state.json

peers:
  - server_id: 2
    hostname: 127.0.0.1
    port: 8082
  - server_id: 3
    hostname: 127.0.0.1
    port: 8083
```

> Tip: the examples use `3000` ms so elections are easy to follow in the logs. Lower it (e.g. `300`) for faster failover.

### Reset the cluster

```bash
rm -rf data/
```

### Tests

```bash
go test ./...
```

Right now the tests cover the file-based log storage (`internal/raft/storage/log_file_test.go`).

### Using the `raft` package directly

`cmd/server` is a thin wrapper. To build a node in your own code or in a test, pass everything in through `raft.Config`:

```go
node, err := raft.NewRaftNode(logger, raft.Config{
	ServerID:              1,
	ElectionTimeoutBaseMs: 300,
	Transport:             transport.NewHttpTransport(logger, "127.0.0.1", 8081),
	Peers: []raft.Peer{
		raft.NewPeer(2, transport.NewHttpTransport(logger, "127.0.0.1", 8082)),
		raft.NewPeer(3, transport.NewHttpTransport(logger, "127.0.0.1", 8083)),
	},
	StateStore: storage.NewStateFile(logger, "./data/node-1/state.json"),
})
if err != nil {
	log.Fatal(err)
}
node.Run() // blocks
```

`Transport`, `StateStore` and `LogStore` are interfaces, so tests can pass in-memory versions.

---

## Status & roadmap

### Known issues

- **Client writes would crash the Master.** `cmd/server` doesn't pass a `LogStore`, so `appendLogEntry` (called by `POST /user_entries` on the Master) calls a method on a nil interface.
- **The majority-wait loop in `HandleClientAppendEntry` never runs.** Its condition (`grantedCount >= majority`) is false at the start, so the Master reports success without waiting for any follower.

### Log replication (in progress)

What exists:
- The Master keeps a `FollowerInfo` per peer (`synced`, last known log index and term).
- `HandleClientAppendEntry` appends the entry locally, sends it to all peers, and waits up to 500 ms.
- `syncLogWithFollower` / `determineNextAppendEntriesRequest` walk back through a follower's log until it matches the Master's, using the `LastLogIndex` / `LastLogTerm` that each `AppendEntriesResponse` returns.

Still to do:
- [ ] Create a `storage.LogFile` in `cmd/server` and pass it as `raft.Config.LogStore` (it needs its own path setting, separate from the state file).
- [ ] Load the log from disk on startup. `Raft.logs` currently starts empty, so `latestLogEntry()` always returns `(0, 0)`, which affects the vote and pre-vote log checks.
- [ ] Implement `LogFile.GetLogEntriesStartAt` / `GetLogEntriesFromTermBeginning` (currently they return empty slices).
- [ ] Follower-side consistency check: reject AppendEntries when the follower has no entry matching `PrevLogIndex` / `PrevLogTerm`, delete conflicting entries, and append the new ones. Right now `Follower.HandleAppendEntries` only checks the term.
- [ ] Track `nextIndex` / `matchIndex` per follower, and fill in the real `PrevLogIndex` / `PrevLogTerm` in heartbeats (they are hard-coded to `0` for now).
- [ ] Replicate in the background with each heartbeat, not only when a client writes.
- [ ] `Raft.appendLogEntry` uses `lastApplied` as the index. The index should come from the end of the log. The file storage happens to override it.

### Commit & state machine (not started)

- [ ] Move `commitIndex` forward on the Master once a majority's `matchIndex` reaches an entry **from the current term** (§5.4.2).
- [ ] Followers set `commitIndex = min(LeaderCommitIndex, index of the last new entry)`.
- [ ] Add a `StateMachine` interface (e.g. a simple key-value store) and an apply loop that runs entries `lastApplied+1 … commitIndex` in order.
- [ ] Reply to the client only after its entry has been **applied**, not just stored.
- [ ] Have non-Master nodes send clients to the Master (currently they return an empty response).

### General TODO

- [ ] Fix deadlocks on state change: wrap every `transition <-` send in a `select` with `stopSignal`, and don't send on `timerResetEvent` from the event loop when the follower goroutine may be blocked.
- [ ] Step down immediately when a vote or pre-vote reply carries a higher term (Candidate and Pre-Candidate currently ignore `resp.Term`).
- [ ] Fix `promoteToCandidate` ending the pre-vote round early: count replies against the number of peers, not `len(responses)`.
- [ ] Fix data races: protect `Master.followers` (read by broadcast goroutines, written by the event loop) and the `isRunning` flags. Use `go test -race` / `go run -race`.
- [ ] Save term/vote before starting the new state in `handleChangeState`, handle its returned error, and `Sync()` the state and log files before replying.
- [ ] `Master.HandlePreVote` should return its current term (it returns `Term: 0`).
- [ ] Set `ServerID` in `PreVoteRequest`.
- [ ] Move hard-coded timeouts into the config (HTTP client 30 s, client-write wait 500 ms, election jitter 500 ms), and derive the heartbeat interval from the base election timeout instead of a random one.
- [ ] Add integration tests that start an in-process cluster (election, leader failover, network partition).

---

## References

- Diego Ongaro & John Ousterhout, [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf)
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation) (PhD thesis; Pre-Vote is §9.6)
- [raft.github.io](https://raft.github.io/) — visualizations and other implementations
