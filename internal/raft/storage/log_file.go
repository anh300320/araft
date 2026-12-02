package storage

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/anh300320/araft/internal/raft/types"
)

type LogFile struct {
	DataFilePath string
}

func (l *LogFile) AppendEntry(logEntry types.LogEntry) (types.LogEntry, error) {
	fileExists, err := fileExists(l.DataFilePath)
	if err != nil {
		return types.LogEntry{}, fmt.Errorf("failed to check if data file exists %w", err)
	}

	f, err := os.OpenFile(l.DataFilePath, os.O_RDWR|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return types.LogEntry{}, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return types.LogEntry{}, err
	}

	isEmpty := info.Size() == 0
	lastEntry := types.LogEntry{}
	if fileExists && !isEmpty {
		lastEntry, err = l.getLastEntry(f)
		if err != nil {
			return types.LogEntry{}, fmt.Errorf("failed to load last entry %w", err)
		}
	}

	logEntry.Index = lastEntry.Index + 1
	err = l.writeLogEntry(f, logEntry)
	return logEntry, err
}

func (l *LogFile) getLastEntry(f *os.File) (types.LogEntry, error) {
	lastLine, err := l.loadLastDataLine(f)
	if err != nil {
		return types.LogEntry{}, err
	}
	return l.parseLine(lastLine)
}

func (l *LogFile) parseLine(line string) (types.LogEntry, error) {
	cells := strings.Split(line, "|")
	if len(cells) != 3 {
		return types.LogEntry{}, fmt.Errorf("corrupted data, line: %s, cells = %s", line, cells)
	}
	index, err := strconv.Atoi(cells[0])
	if err != nil {
		return types.LogEntry{}, fmt.Errorf("corrupted data, line: %s, err %w", line, err)
	}
	term, err := strconv.Atoi(cells[1])
	if err != nil {
		return types.LogEntry{}, fmt.Errorf("corrupted data, line: %s, err %w", line, err)
	}
	data := cells[2]
	return types.LogEntry{
		Index: types.LogIndex(index),
		Term:  types.Term(term),
		Data:  data,
	}, nil
}

func (l *LogFile) writeLogEntry(f *os.File, logEntry types.LogEntry) error {
	_, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("failed to go to the EOF to append %w", err)
	}
	dataLine := []string{strconv.FormatInt(logEntry.Index, 10), strconv.FormatInt(int64(logEntry.Term), 10), logEntry.Data}
	dataLineStr := strings.Join(dataLine, "|") + "\n"
	_, err = f.WriteString(dataLineStr)
	if err != nil {
		return fmt.Errorf("failed to write data line %w", err)
	}
	return nil
}

func (l *LogFile) loadLastDataLine(f *os.File) (string, error) {
	loadedLastLine := false
	bufferSize := 4 * 1024 // read a chunk of 4KB at a time
	buffer := make([]byte, bufferSize)
	lastLine := ""

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("failed to get stat of err = %w", err)
	}
	fileSize := info.Size()
	_, err = f.Seek(0, io.SeekEnd)
	if err != nil {
		return "", fmt.Errorf("failed to seek end of file, err = %w", err)
	}
	readOffset := fileSize
	firstRead := true
	for !loadedLastLine && readOffset != 0 {
		step := -min(readOffset, int64(bufferSize))
		readOffset, err = f.Seek(int64(step), io.SeekCurrent)
		if err != nil {
			return "", fmt.Errorf("failed to seek step %d, err = %w", step, err)
		}
		readByteCnt, err := f.ReadAt(buffer, readOffset)
		if err != nil && err != io.EOF {
			return "", err
		}
		bufferRunes := []rune(string(buffer[:min(readByteCnt, len(buffer))]))

		occurence := 1
		if firstRead {
			occurence = 2
		}
		nextLineIndex := l.searchFromRightSide(bufferRunes, "\n", occurence)
		left := 0
		if nextLineIndex != -1 {
			left = nextLineIndex
			loadedLastLine = true
		}
		lastLine = string(bufferRunes[left:]) + lastLine
		firstRead = false
	}

	if lastLine == "" {
		return "", fmt.Errorf("failed to get the last line, unknown error")
	}
	return strings.TrimSpace(lastLine), nil
}

func (l *LogFile) searchFromRightSide(s []rune, ch string, occurence int) int {
	cnt := 0
	for i := len(s) - 1; i >= 0; i-- {
		if string(s[i]) == ch {
			cnt += 1
			if cnt == occurence {
				return i
			}
		}
	}
	return -1
}

func (l *LogFile) GetLogEntriesStartAt(logIndex types.LogIndex, limit int) ([]types.LogEntry, error) {
	result := make([]types.LogEntry, 0)
	return result, nil
}

func (l *LogFile) GetLogEntriesFromTermBeginning(term types.Term, limit int) ([]types.LogEntry, error) {
	result := make([]types.LogEntry, 0)
	return result, nil
}
