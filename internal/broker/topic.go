package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	stdlog "log"

	"github.com/Kaal-09/Kafka/internal/log"
)

var (
	ErrInvalidTopicName           = errors.New("topic: invalid name")
	ErrInvalidPartitionCount      = errors.New("topic: invalid partition count")
	ErrPartitionNotFound          = errors.New("topic: partition not found")
	ErrTopicClosed                = errors.New("topic: closed")
	ErrRecordTooLarge             = errors.New("topic: record too large")
	ErrTopicDoesntExistInMetadata = errors.New("topic: topic doesnt exist in metadata")
	ErrPartitionIdTooLarge        = errors.New("topic: partition id, too large")
	ErrPartitionIdInvalid         = errors.New("topic: partition id must be the next free id")
	ErrPartitionSync              = errors.New("topic: cant sync the partition")
	ErrTopicPartiallyClosed       = errors.New("topic: not all partitions are nesessarily closed")
	ErrTopicPartiallyRemoved      = errors.New("topic: not all partitions may be removed")
)

// Topic.mu guards partitions and closed. Exported methods take it once;
// unexported helpers expect the caller to hold it.
type Topic struct {
	mu            sync.RWMutex
	id            uint16
	name          string
	dir           string
	partitions    []*Partition // index == partition id
	maxRecordSize uint32
	logConfig     log.Config
	config        Config
	closed        bool
}

// NewTopic opens a topic. Unless hardSet is true, the partition count may be
// raised to the count stored in metadata.
func NewTopic(id uint16, name string, dir string, partitionCnt uint16, maxRecordSize uint32, logConfig log.Config, config Config, hardSet bool) (*Topic, error) {
	t := &Topic{
		id:            id,
		name:          name,
		dir:           dir,
		maxRecordSize: maxRecordSize,
		logConfig:     logConfig,
		config:        config,
	}

	if err := t.setup(partitionCnt, hardSet); err != nil {
		return nil, fmt.Errorf("topic: setup failed: %w", errors.Join(err, t.CloseAll()))
	}
	return t, nil
}

func (t *Topic) setup(partitionCnt uint16, hardSet bool) error {
	if !hardSet {
		if partitionCnt == 0 {
			partitionCnt = t.config.DefaultPartitionCnt
		}

		stored, err := t.extractMetadata()
		if err != nil && !errors.Is(err, ErrTopicDoesntExistInMetadata) && !errors.Is(err, os.ErrNotExist) {
			// not fatal, but don't hide it
			stdlog.Printf("topic %s: reading metadata: %v", t.name, err)
		}
		if stored > partitionCnt {
			partitionCnt = stored
		}
	}

	return t.addPartitions(partitionCnt)
}

// openPartition tries once, then retries the configured number of times.
func (t *Topic) openPartition(id uint16) (*Partition, error) {
	part, err := NewPartition(t.dir, id, t.logConfig)
	for i := 0; err != nil && i < int(t.config.PartitionCreationFaliureRetryCnt); i++ {
		part, err = NewPartition(t.dir, id, t.logConfig)
	}
	return part, err
}

// addPartitions appends cnt partitions. Those opened before a failure are kept.
func (t *Topic) addPartitions(cnt uint16) error {
	if int(cnt) > math.MaxUint16-len(t.partitions) {
		return ErrInvalidPartitionCount
	}
	for i := 0; i < int(cnt); i++ {
		part, err := t.openPartition(uint16(len(t.partitions)))
		if err != nil {
			return err
		}
		t.partitions = append(t.partitions, part)
	}
	return nil
}

// NewPartition adds one partition; id must be the next free one.
func (t *Topic) NewPartition(id uint16) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrTopicClosed
	}
	if int(id) != len(t.partitions) {
		return ErrPartitionIdInvalid
	}
	return t.addPartitions(1)
}

// AddPartitions increases the topic's total partition count by cntAdded.
func (t *Topic) AddPartitions(cntAdded uint16) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrTopicClosed
	}
	return t.addPartitions(cntAdded)
}

func (t *Topic) extractMetadata() (uint16, error) {
	file, err := os.ReadFile(filepath.Join(t.config.AbsDataDir, t.config.DataDirMetadataFileName))
	if err != nil {
		return 0, err
	}

	var topics map[string]json.RawMessage
	if err := json.Unmarshal(file, &topics); err != nil {
		return 0, err
	}
	raw, ok := topics[strconv.Itoa(int(t.id))]
	if !ok {
		return 0, ErrTopicDoesntExistInMetadata
	}

	var stored struct{ PartitionCnt uint16 }
	if err := json.Unmarshal(raw, &stored); err != nil {
		return 0, err
	}
	return stored.PartitionCnt, nil
}

// GetPartition retrieves a partition using its ID.
func (t *Topic) GetPartition(id uint16) (*Partition, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.getPartition(id)
}

// getPartition expects the caller to hold t.mu.
func (t *Topic) getPartition(id uint16) (*Partition, error) {
	if t.closed {
		return nil, ErrTopicClosed
	}
	if int(id) >= len(t.partitions) {
		return nil, ErrPartitionIdTooLarge
	}
	return t.partitions[id], nil
}

func (t *Topic) Append(partitionID uint16, record []byte) (uint64, error) {
	if t.maxRecordSize > 0 && uint64(len(record)) > uint64(t.maxRecordSize) {
		return 0, ErrRecordTooLarge
	}
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}
	return part.Append(record)
}

func (t *Topic) Read(partitionID uint16, offset uint64) ([]byte, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return nil, err
	}
	return part.Read(offset)
}

func (t *Topic) ID() uint16            { return t.id }
func (t *Topic) Name() string          { return t.name }
func (t *Topic) MaxRecordSize() uint32 { return t.maxRecordSize }

func (t *Topic) PartitionCount() uint16 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return uint16(len(t.partitions))
}

func (t *Topic) PartitionIDs() []uint16 {
	t.mu.RLock()
	defer t.mu.RUnlock()

	ids := make([]uint16, len(t.partitions))
	for i, part := range t.partitions {
		ids[i] = part.id
	}
	return ids
}

func (t *Topic) LowestOffsetUsed(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}
	return part.LowestOffsetUsed()
}

func (t *Topic) HighestOffsetUsed(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}
	return part.HighestOffsetUsed()
}

func (t *Topic) NextOffset(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}
	return part.NextOffset()
}

func (t *Topic) Size() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var total uint64
	for _, part := range t.partitions {
		total += part.Size()
	}
	return total
}

func (t *Topic) Sync(partitionID uint16) error {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return errors.Join(ErrPartitionSync, err)
	}
	return t.syncPartition(part)
}

func (t *Topic) syncPartition(part *Partition) error {
	err := part.Sync()
	for i := 0; err != nil && i < int(t.config.PartitionSyncRetryCnt); i++ {
		err = part.Sync()
	}
	return err
}

func (t *Topic) SyncAll() error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.closed {
		return ErrTopicClosed
	}
	var errs []error
	for _, part := range t.partitions {
		errs = append(errs, t.syncPartition(part))
	}
	return errors.Join(errs...)
}

// Close closes one partition. Closing it twice is not an error.
func (t *Topic) Close(partitionID uint16) error {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return err
	}
	if err := part.Close(); !errors.Is(err, ErrPartionClosed) {
		return err
	}
	return nil
}

// CloseAll closes every partition and then the topic.
func (t *Topic) CloseAll() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrTopicClosed
	}
	t.closed = true

	var errs []error
	for _, part := range t.partitions {
		if err := part.Close(); err != nil && !errors.Is(err, ErrPartionClosed) {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		errs = append([]error{ErrTopicPartiallyClosed}, errs...)
	}
	return errors.Join(errs...)
}

// Remove deletes one partition's data. Its id stays taken.
func (t *Topic) Remove(partitionID uint16) error {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return err
	}
	return removePartition(part)
}

// removePartition also deletes the data of an already closed partition.
func removePartition(part *Partition) error {
	err := part.Remove()
	if errors.Is(err, ErrPartionClosed) {
		return os.RemoveAll(part.storageDir)
	}
	return err
}

// RemoveAll deletes every partition's data and closes the topic.
func (t *Topic) RemoveAll() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrTopicClosed
	}
	t.closed = true

	var errs []error
	for _, part := range t.partitions {
		if err := removePartition(part); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		errs = append([]error{ErrTopicPartiallyRemoved}, errs...)
	}
	return errors.Join(errs...)
}
