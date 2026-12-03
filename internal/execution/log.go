package execution

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Log is an append-only events.jsonl writer.
type Log struct {
	path string
	file *os.File
	mu   sync.Mutex
	seq  uint64
}

// CreateLog opens (or replaces) an events.jsonl file for a new run.
func CreateLog(path string) (*Log, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("无法创建事件目录：%w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("无法打开事件文件：%w", err)
	}
	return &Log{path: path, file: f}, nil
}

// Path returns the JSONL path.
func (l *Log) Path() string { return l.path }

// LastSequence is the last assigned sequence number.
func (l *Log) LastSequence() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seq
}

// Append writes one event, assigns the next sequence, and flushes to disk.
func (l *Log) Append(ev Event) (Event, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return ev, fmt.Errorf("事件日志已关闭")
	}
	l.seq++
	ev.Sequence = l.seq
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return ev, fmt.Errorf("无法编码事件：%w", err)
	}
	if _, err := l.file.Write(append(data, '\n')); err != nil {
		return ev, fmt.Errorf("无法写入事件：%w", err)
	}
	if err := l.file.Sync(); err != nil {
		return ev, fmt.Errorf("无法同步事件文件：%w", err)
	}
	return ev, nil
}

// Close closes the log file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

// ReadEvents re-reads a complete events.jsonl file in order.
func ReadEvents(path string) ([]Event, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("无法读取事件文件：%w", err)
	}
	var events []Event
	sc := bufio.NewScanner(bytes.NewReader(data))
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, 4*1024*1024)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var ev Event
		if err := dec.Decode(&ev); err != nil {
			return nil, fmt.Errorf("事件文件第 %d 行不是合法 JSON：%w", lineNo, err)
		}
		events = append(events, ev)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("读取事件文件失败：%w", err)
	}
	for i := 1; i < len(events); i++ {
		if events[i].Sequence <= events[i-1].Sequence {
			return nil, fmt.Errorf("事件序号不是单调递增：第 %d 条为 %d，前一条为 %d", i+1, events[i].Sequence, events[i-1].Sequence)
		}
	}
	return events, nil
}

// WriteReport writes report.json atomically.
func WriteReport(path string, rep Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ReadReport loads a previously written report.json.
func ReadReport(path string) (*Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var rep Report
	if err := dec.Decode(&rep); err != nil {
		return nil, err
	}
	return &rep, nil
}
