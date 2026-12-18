// storage engine v1
package log

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	ErrLogOffsetOutOfRange = errors.New("log: offset out of range")
	ErrLogClosed           = errors.New("log: closed")
	ErrLogEmpty            = errors.New("log: empty")
	ErrRecordTooLarge      = errors.New("log: record exceeds segment capacity")
	ErrLogPartiallyClosed  = errors.New("log: segments maybe partially closed")
)

type Log struct {
	mu            sync.RWMutex
	dir           string
	config        Config
	segments      []*segment
	activeSegment *segment
	closed        bool
}

func NewLog(dir string, c Config) (*Log, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("log: create directory: %w", err)
	}

	l := &Log{
		dir:      dir,
		config:   c,
		segments: make([]*segment, 0),
	}

	if err := l.setup(); err != nil {
		return nil, fmt.Errorf(
			"log: setup failed: %w",
			errors.Join(err, l.Close()),
		)
	}

	return l, nil
}

func (l *Log) setup() error {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return fmt.Errorf("log: read directory: %w", err)
	}

	var baseOffsets []uint64

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		ext := filepath.Ext(name)

		if ext != ".store" {
			continue
		}

		base := strings.TrimSuffix(name, ext)
		offset, err := strconv.ParseUint(base, 10, 64)
		if err != nil {
			return fmt.Errorf(
				"log: invalid segment filename %q: %w",
				name, err,
			)
		}

		baseOffsets = append(baseOffsets, offset)
	}

	sort.Slice(baseOffsets, func(i, j int) bool {
		return baseOffsets[i] < baseOffsets[j]
	})

	for _, offset := range baseOffsets {
		if err := l.newSegment(offset); err != nil {
			return fmt.Errorf(
				"log: open segment %d: %w",
				offset, err,
			)
		}
	}

	if len(l.segments) == 0 {
		return l.newSegment(0)
	}

	return nil
}

func (l *Log) Append(record []byte) (uint64, error) {
	currOffset, err := l.activeSegment.Append(record)
	nextOffset := l.activeSegment.NextOffset()
	if err != nil {
		if err == ErrSegmentFull {
			if err := l.newSegment(nextOffset); err != nil {
				return 0, err
			}

			return nextOffset, nil
		}

		return 0, err
	}

	return currOffset, nil
}

func (l *Log) Read(offset uint64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return nil, ErrLogClosed
	}

	s, err := l.findSegment(offset)
	if err != nil {
		return nil, err
	}

	return s.Read(offset)
}

func (l *Log) findSegment(offset uint64) (*segment, error) {
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].baseOffset > offset
	})

	if i == 0 {
		return nil, ErrOffsetOutOfRange
	}

	s := l.segments[i-1]

	if offset >= s.NextOffset() {
		return nil, ErrOffsetOutOfRange
	}

	return s, nil
}

func (l *Log) newSegment(baseOffset uint64) error {
	segRef, err := newSegment(l.dir, baseOffset, l.config)
	if err != nil {
		return fmt.Errorf("log: opening an existig segment / creating a new segment: %w", err)
	}
	l.segments = append(l.segments, segRef)
	l.activeSegment = segRef

	return nil
}

func (l *Log) LowestOffsetUsed() (uint64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return 0, ErrLogClosed
	}

	for _, s := range l.segments {
		if s.NextOffset() > s.baseOffset {
			return s.baseOffset, nil
		}
	}

	return 0, ErrLogEmpty
}

func (l *Log) HighestOffsetUsed() (uint64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return 0, ErrLogClosed
	}

	for i := len(l.segments) - 1; i >= 0; i-- {
		s := l.segments[i]
		next := s.NextOffset()

		if next > s.baseOffset {
			return next - 1, nil
		}
	}

	return 0, ErrLogEmpty
}

func (l *Log) NextOffset() uint64 {
	if l.activeSegment == nil {
		return 0
	}

	return l.activeSegment.NextOffset()
}

// Size returns the total logical size of all store and index files.
func (l *Log) Size() (uint64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return 0, ErrLogClosed
	}

	var totalSize uint64
	totalSize = 0
	for _, s := range l.segments {
		totalSize += s.index.Size()
		totalSize += s.store.Size()
	}

	return totalSize, nil
}

func (l *Log) SegmentCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return len(l.segments)
}

func (l *Log) Truncate(lowest uint64) error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return ErrLogClosed
	}

	var newSegList []*segment
	for _, s := range l.segments {
		if s.baseOffset >= lowest {
			newSegList = append(newSegList, s)
		} else {
			s.Remove()
		}
	}

	l.segments = newSegList
	return nil
}

func (l *Log) Sync() error {
	return l.activeSegment.Sync()
}

func (l *Log) Close() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return ErrLogClosed
	}

	for _, s := range l.segments {
		if err := s.Close(); err != nil {
			return ErrLogPartiallyClosed
		}
	}

	return nil
}

// Remove closes the log and removes its storage directory.
func (l *Log) Remove() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return ErrLogClosed
	}

	if err := l.Close(); err != nil {
		return err
	}
	if err := os.RemoveAll(l.dir); err != nil {
		return err
	}
	l.segments = nil

	return nil
}

// Reset removes existing segments and initializes an empty log.
func (l *Log) Reset() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return ErrLogClosed
	}

	if err := l.Remove(); err != nil {
		return err
	}
	if err := os.MkdirAll(l.dir, 0755); err != nil {
		return fmt.Errorf("log: create directory: %w", err)
	}
	if err := l.newSegment(0); err != nil {
		return err
	}

	return nil
}
