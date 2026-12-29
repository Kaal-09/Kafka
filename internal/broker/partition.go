package broker

import (
	"errors"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/Kaal-09/Kafka/internal/log"
)

var (
	ErrPartionClosed    = errors.New("partition: closed")
	ErrOffsetOutOfRange = errors.New("partition: offset out of range")
)

type Partition struct {
	mu         sync.RWMutex
	id         uint16
	storageDir string
	log        *log.Log
	closed     bool
}

func NewPartition(topicDir string, id uint16, cfg log.Config) (*Partition, error) {
	dir := filepath.Join(topicDir, strconv.Itoa(int(id)))
	l, err := log.NewLog(dir, cfg)
	if err != nil {
		return nil, err
	}
	return &Partition{id: id, storageDir: dir, log: l}, nil
}

// Append takes the write lock, so only one append runs at a time.
func (p *Partition) Append(record []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return 0, ErrPartionClosed
	}
	return p.log.Append(record)
}

func (p *Partition) Read(offset uint64) ([]byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, ErrPartionClosed
	}
	return p.read(offset)
}

// read expects the caller to hold p.mu.
func (p *Partition) read(offset uint64) ([]byte, error) {
	rec, err := p.log.Read(offset)
	if errors.Is(err, log.ErrOffsetOutOfRange) {
		return nil, ErrOffsetOutOfRange
	}
	return rec, err
}

// ReadBatch returns up to max records starting at offset.
// An empty result with no error means the reader is caught up.
func (p *Partition) ReadBatch(offset uint64, max int) ([][]byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, ErrPartionClosed
	}
	next := p.log.NextOffset()
	if offset > next {
		return nil, ErrOffsetOutOfRange
	}

	var out [][]byte
	for ; offset < next && len(out) < max; offset++ {
		rec, err := p.read(offset)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (p *Partition) LowestOffsetUsed() (uint64, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return 0, ErrPartionClosed
	}
	return p.log.LowestOffsetUsed()
}

func (p *Partition) HighestOffsetUsed() (uint64, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return 0, ErrPartionClosed
	}
	return p.log.HighestOffsetUsed()
}

func (p *Partition) NextOffset() (uint64, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return 0, ErrPartionClosed
	}
	return p.log.NextOffset(), nil
}

func (p *Partition) Size() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return 0
	}
	return p.log.Size()
}

func (p *Partition) Sync() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPartionClosed
	}
	return p.log.Sync()
}

func (p *Partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPartionClosed
	}
	p.closed = true
	return p.log.Close()
}

// Remove deletes the data. It works on open partitions only.
func (p *Partition) Remove() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPartionClosed
	}
	p.closed = true
	return p.log.Remove()
}
