package log

import (
	"bufio"
	"encoding/binary"
	"errors"
	"os"
	"sync"
)

var (
	ErrInvalidPos = errors.New("store: invalid position")
	ErrCorrupt    = errors.New("store: record length exceeds file size")
)
var enc = binary.BigEndian

const lenWidth = 8

type store struct {
	*os.File
	mu   sync.Mutex
	buf  *bufio.Writer
	size uint64
}

func newStore(f *os.File) (*store, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := uint64(fi.Size())
	return &store{
		File: f,
		size: size,
		buf:  bufio.NewWriter(f),
	}, nil
}

// Append writes p to the store.
// Returns: n = total bytes written, pos = where this record starts.
func (s *store) Append(p []byte) (n uint64, pos uint64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pos = s.size
	if err := binary.Write(s.buf, enc, uint64(len(p))); err != nil {
		return 0, 0, err
	}

	w, err := s.buf.Write(p)
	if err != nil {
		return 0, 0, err
	}

	w += lenWidth
	s.size += uint64(w)
	return uint64(w), pos, nil
}

// Read returns the record that starts at pos.
func (s *store) Read(pos uint64) (b []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err = s.buf.Flush(); err != nil {
		return nil, err
	}
	if pos+lenWidth > s.size {
		return nil, ErrInvalidPos
	}
	size := make([]byte, lenWidth)
	_, err = s.File.ReadAt(size, int64(pos))
	if err != nil {
		return nil, err
	}
	if pos+lenWidth+enc.Uint64(size) > s.size {
		return nil, ErrCorrupt
	}
	b = make([]byte, enc.Uint64(size))
	_, err = s.File.ReadAt(b, int64(pos+lenWidth))
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Flush pushes buffered bytes to the OS (not necessarily to the physical disk).
func (s *store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Flush()
}

// Size returns the logical size of the store, including buffered bytes.
func (s *store) Size() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

func (s *store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.buf.Flush(); err != nil {
		return err
	}
	return s.File.Close()
}

func (s *store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.File.Sync()
}
