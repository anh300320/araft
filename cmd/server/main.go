package main

import (
	"flag"

	"github.com/anh300320/araft/internal/config"
	"github.com/anh300320/araft/internal/raft"
	"github.com/anh300320/araft/internal/raft/storage"
	"github.com/anh300320/araft/internal/raft/transport"
	"github.com/anh300320/araft/internal/raft/types"
	"go.uber.org/zap"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to raft config file")
	flag.Parse()

	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	node, err := raft.NewRaftNode(logger, raft.Config{
		ServerID:              types.ServerID(cfg.NodeID),
		ElectionTimeoutBaseMs: cfg.ElectionTimeoutBaseMs,
		Transport:             transport.NewHttpTransport(logger, cfg.Hostname, cfg.Port),
		Peers:                 buildPeers(logger, cfg),
		StateStore:            storage.NewStateFile(logger, cfg.StatePath()),
	})
	if err != nil {
		logger.Fatal("failed to create raft node", zap.Int("node_id", cfg.NodeID), zap.Error(err))
	}
	node.Run()
}

func buildPeers(logger *zap.Logger, cfg config.Config) []raft.Peer {
	peers := make([]raft.Peer, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		if p.ServerID == cfg.NodeID {
			continue
		}
		peers = append(peers, raft.NewPeer(
			types.ServerID(p.ServerID),
			transport.NewHttpTransport(logger, p.Hostname, p.Port), // TODO: use a different logger here
		))
	}
	return peers
}
