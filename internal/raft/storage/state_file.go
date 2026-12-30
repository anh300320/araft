package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"go.uber.org/zap"
)

type StateFile struct {
	Path   string
	logger *zap.Logger
}

func NewStateFile(logger *zap.Logger, dataPath string) *StateFile {
	return &StateFile{
		Path:   dataPath,
		logger: logger,
	}
}

func (s *StateFile) UpdateState(state NodeState) error {
	tempFileName := filepath.Base(s.Path) + ".*"
	err := os.MkdirAll(filepath.Dir(s.Path), 0755)
	if err != nil {
		s.logger.Error("failed to create directory", zap.String("dir", filepath.Dir(s.Path)), zap.Error(err))
	}
	tempFile, err := os.CreateTemp(filepath.Dir(s.Path), tempFileName)
	if err != nil {
		s.logger.Error("failed to create temp file", zap.String("filename", tempFileName), zap.Error(err))
		return err
	}
	defer tempFile.Close()
	defer os.Remove(tempFile.Name())

	encoder := json.NewEncoder(tempFile)
	err = encoder.Encode(state)
	if err != nil {
		s.logger.Error("failed to write state to file", zap.String("path", tempFile.Name()))
		return err
	}

	if err = tempFile.Sync(); err != nil {
		s.logger.Error("failed to sync the temp file")
		return err
	}

	err = os.Rename(tempFile.Name(), s.Path)
	if err != nil {
		s.logger.Error("failed to write new persistent state")
		return err
	}
	return err
}

func (s *StateFile) GetState() (*NodeState, error) {
	fileExists, err := fileExists(s.Path)
	if err != nil {
		return nil, err
	}
	if !fileExists {
		return &NodeState{
			Term:     0,
			VotedFor: 0,
		}, nil
	}

	data, err := os.ReadFile(s.Path)
	if err != nil {
		s.logger.Error("failed to read file", zap.Error(err), zap.String("path", s.Path))
		return nil, err
	}
	var currState NodeState
	err = json.Unmarshal(data, &currState)
	if err != nil {
		s.logger.Error("failed to unmarshal node state", zap.Error(err), zap.String("content", string(data)))
		return nil, err
	}
	return &currState, err
}

func fileExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}
