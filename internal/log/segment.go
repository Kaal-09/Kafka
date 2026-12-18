package log

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var (
	ErrSegmentFull   = errors.New("segment: full, roll to a new segment")
	ErrOffsetInvalid = errors.New("segment: offset not in this segment")
)

// segment ties one store and one index together.
// It translates global offsets (what consumers use) into index rows
// (relative to baseOffset) and then into byte positions in the store.
type segment struct {
	mu         sync.RWMutex
	store      *store
	index      *index
	baseOffset uint64 // global offset of this segment's first record
	nextOffset uint64 // global offset the next Append will get
	config     Config
}

func segmentName(dir string, baseOffset uint64, ext string) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.%s", baseOffset, ext))
}

// newSegment opens (or creates) <dir>/<baseOffset>.store and .index
// and recovers nextOffset from the last index entry.
func newSegment(dir string, baseOffset uint64, c Config) (*segment, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}

	storeFile, err := os.OpenFile(
		segmentName(dir, baseOffset, "store"),
		os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644,
	)
	if err != nil {
		return nil, err
	}
	indexFile, err := os.OpenFile(
		segmentName(dir, baseOffset, "index"),
		os.O_RDWR|os.O_CREATE, 0644,
	)
	if err != nil {
		storeFile.Close()
		return nil, err
	}

	st, err := newStore(storeFile)
	if err != nil {
		storeFile.Close()
		indexFile.Close()
		return nil, err
	}
	idx, err := newIndex(indexFile, c.MaxIndexBytes)
	if err != nil {
		storeFile.Close()
		indexFile.Close()
		return nil, err
	}

	s := &segment{
		store:      st,
		index:      idx,
		baseOffset: baseOffset,
		config:     c,
	}

	// Recover nextOffset: empty index -> start at base, else last row + 1.
	rel, _, err := idx.Last()
	switch {
	case errors.Is(err, ErrIndexEmpty):
		s.nextOffset = baseOffset
	case err != nil:
		s.Close()
		return nil, err
	default:
		s.nextOffset = baseOffset + uint64(rel) + 1
	}
	return s, nil
}

// Append stores record and returns its global offset.
func (s *segment) Append(record []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isMaxed() {
		return 0, ErrSegmentFull
	}

	cur := s.nextOffset

	// 1. data goes into the store; it reports where the record starts.
	_, pos, err := s.store.Append(record)
	if err != nil {
		return 0, err
	}
	// 2. make sure the bytes reached the OS before the index points at them.
	if err := s.store.Flush(); err != nil {
		return 0, err
	}
	// 3. index row: relative offset -> byte position.
	if err := s.index.Write(uint32(cur-s.baseOffset), pos); err != nil {
		return 0, err
	}

	s.nextOffset++
	return cur, nil
}

// Read returns the record stored at global offset.
func (s *segment) Read(offset uint64) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check the range first: offset-baseOffset would wrap if offset < base.
	if offset < s.baseOffset || offset >= s.nextOffset {
		return nil, ErrOffsetInvalid
	}

	_, pos, err := s.index.Read(uint32(offset - s.baseOffset))
	if err != nil {
		return nil, err
	}
	return s.store.Read(pos)
}

// IsMaxed reports whether the segment should stop taking records.
func (s *segment) IsMaxed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isMaxed()
}

func (s *segment) isMaxed() bool {
	return s.store.Size() >= s.config.MaxStoreBytes || s.index.IsFull()
}

// NextOffset is the offset the next Append will receive.
func (s *segment) NextOffset() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextOffset
}

// Close flushes the store, syncs the index and closes both files.
func (s *segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.store.Close() // flushes the buffer first
	if serr := s.index.Close(); err == nil {
		err = serr
	}
	if cerr := s.index.Close(); err == nil {
		err = cerr
	}
	return err
}

// Remove closes the segment and deletes both files.
func (s *segment) Remove() error {
	storeName, indexName := s.store.Name(), s.index.Name()
	if err := s.Close(); err != nil {
		return err
	}
	if err := os.Remove(indexName); err != nil {
		return err
	}
	return os.Remove(storeName)
}

func (s *segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.store.Sync(); err != nil {
		return err
	}
	if err := s.index.Sync(); err != nil {
		return err
	}

	return nil
}
