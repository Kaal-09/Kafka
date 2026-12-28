package broker

import (
	"errors"

	"github.com/Kaal-09/Kafka/internal/log"
)

type Partition struct {
	id         uint16
	storageDir string
	log        *log.Log
}

var (
	ErrPartionClosed = errors.New("partition: Partition is closed")
)

func NewPartition(id uint16) (*Partition, error) {
	var tempPart Partition
	return &tempPart, nil
}

func (p *Partition) Append(record []byte) (uint64, error) {
	return 0, nil
}

func (p *Partition) Read(offset uint64) ([]byte, error) {
	return nil, nil
}

func (p *Partition) LowestOffsetUsed() (uint64, error) {
	return 0, nil
}

func (p *Partition) HighestOffsetUsed() (uint64, error) {
	return 0, nil
}

func (p *Partition) NextOffset() (uint64, error) {
	return 0, nil
}

func (p *Partition) Size() uint64 {
	return 0
}

func (p *Partition) Sync() error {
	return nil
}

func (p *Partition) Close() error {
	return nil
}

func (p *Partition) Remove() error {
	return nil
}
