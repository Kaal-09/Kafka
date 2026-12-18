package log

import (
	"errors"
	"io"
	"math"
	"os"
	"sync"
)

const (
	offWidth = 4
	posWidth = 4
	entWidth = offWidth + posWidth
)

var (
	ErrOffsetOutOfRange = errors.New("index: offset out of range")
	ErrIndexCorrupt     = errors.New("index: corrupt index")
	ErrIndexFull        = errors.New("index: maximum size reached")
	ErrInvalidOffset    = errors.New("index: non-sequential offset")
	ErrPositionOverflow = errors.New("index: position exceeds uint32")
	ErrIndexEmpty       = errors.New("index: no entries")
)

// todo add index recovery.
type index struct {
	*os.File
	mu      sync.RWMutex
	size    uint64
	maxSize uint64
}

func newIndex(f *os.File, maxSize uint64) (*index, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}

	size := uint64(fi.Size())
	if size%entWidth != 0 { // for-now only
		return nil, ErrIndexCorrupt
	}

	if size > maxSize {
		return nil, ErrIndexFull
	}

	return &index{
		File:    f,
		size:    size,
		maxSize: maxSize,
	}, nil
}

func (idx *index) Write(off uint32, pos uint64) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if idx.maxSize-idx.size < entWidth {
		return ErrIndexFull
	}

	if pos > math.MaxUint32 {
		return ErrPositionOverflow
	}

	if uint64(off) != idx.size/entWidth {
		return ErrInvalidOffset
	}

	var entry [entWidth]byte
	enc.PutUint32(entry[:offWidth], off) // for-now only
	enc.PutUint32(entry[offWidth:], uint32(pos))

	n, err := idx.File.WriteAt(entry[:], int64(idx.size))
	if err != nil {
		return err
	}

	if n != entWidth {
		return io.ErrShortWrite
	}

	idx.size += entWidth

	return nil
}

func (idx *index) Read(off uint32) (
	offset uint32, pos uint64, err error,
) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	position := uint64(off) * entWidth
	if position >= idx.size {
		return 0, 0, ErrOffsetOutOfRange
	}

	var entry [entWidth]byte
	_, err = idx.File.ReadAt(entry[:], int64(position))
	if err != nil {
		return 0, 0, err
	}

	offset = enc.Uint32(entry[:offWidth])
	pos = uint64(enc.Uint32(entry[offWidth:]))

	if offset != off {
		return 0, 0, ErrIndexCorrupt
	}

	return offset, pos, nil
}

func (idx *index) Size() uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.size
}

// Last returns the final entry, or ErrIndexEmpty if there are none.
// The segment uses it to recover its next offset after a restart.
func (idx *index) Last() (offset uint32, pos uint64, err error) {
	n := idx.Entries()
	if n == 0 {
		return 0, 0, ErrIndexEmpty
	}
	return idx.Read(uint32(n - 1))
}

func (idx *index) Entries() uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.size / entWidth
}

func (idx *index) IsFull() bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.maxSize-idx.size < entWidth
}

func (idx *index) Sync() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	return idx.File.Sync()
}

func (idx *index) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	return idx.File.Close()
}
