package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

// rssBytes returns the current process RSS in bytes, or nil if it cannot be read.
// Unknown metrics stay nil; they are never invented as zero.
func rssBytes() *uint64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return nil
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return nil
		}
		kib, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return nil
		}
		v := kib * 1024
		return &v
	}
	return nil
}

func dirSizeBytes(path string) *uint64 {
	var total uint64
	err := walkSize(path, &total)
	if err != nil {
		return nil
	}
	return &total
}

func walkSize(path string, total *uint64) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return err
		}
		full := path + string(os.PathSeparator) + entry.Name()
		if entry.IsDir() {
			if err := walkSize(full, total); err != nil {
				return err
			}
			continue
		}
		*total += uint64(info.Size())
	}
	return nil
}

type stopwatch struct {
	start time.Time
}

func startTimer() stopwatch {
	return stopwatch{start: time.Now()}
}

func (s stopwatch) ms() int64 {
	return time.Since(s.start).Milliseconds()
}
