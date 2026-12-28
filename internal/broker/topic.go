package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"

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
	ErrPartitionSync              = errors.New("can sync the partition")
	ErrTopicPartiallyClosed       = errors.New("topic: not all partitions are nesessarily closed")
	ErrTopicPartiallyRemoved      = errors.New("topic: not all partitions may be removed")
)

type Topic struct {
	mu            sync.RWMutex
	id            uint16
	name          string
	dir           string
	partitions    []*Partition
	maxRecordSize uint32
	logConfig     log.Config
	config        Config
	closed        bool
}

// does not gurantee topic with partitionCnt numeber of partitions until hardSet = 1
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
		return nil, fmt.Errorf(
			"topic: setup failed: %w",
			errors.Join(err, t.CloseAll()),
		)
	}

	return t, nil
}

func (t *Topic) setup(partitionCnt uint16, hardSet bool) error {
	if hardSet {
		t.partitions = make([]*Partition, partitionCnt)
		for i := 0; i < int(partitionCnt); i++ {
			if err := t.newPartition(uint16(i)); err != nil {
				return errors.Join(err, t.CloseAll())
			}
		}

		return nil
	}

	if partitionCnt == 0 {
		partitionCnt = t.config.DefaultPartitionCnt
	}

	metadata, err := t.extractMetadata()
	if err != nil {
		if err != ErrTopicDoesntExistInMetadata {
			// will just log the error we cant stop the code bcs of metadata loading faliure
		}
	}
	if metadata > partitionCnt {
		partitionCnt = metadata
	}
	t.partitions = make([]*Partition, partitionCnt)

	for i := 0; i < int(partitionCnt); i++ {
		if err := t.newPartition(uint16(i)); err != nil {
			return errors.Join(err, t.CloseAll())
		}
	}

	return nil
}

func (t *Topic) NewPartition(id uint16) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// will add more validations and faster locking latter
	part, err := NewPartition(id)
	if err != nil {
		// will log error here and lets try 3 times before giving up
		for i := 0; i < int(t.config.PartitionCreationFaliureRetryCnt); i++ {
			tryPart, err := NewPartition(id)
			if err == nil {
				t.partitions = append(t.partitions, tryPart)
				break
			}
			if i == 2 {
				return err
			}
		}
	} else {
		t.partitions = append(t.partitions, part)
	}

	return nil
}

func (t *Topic) newPartition(id uint16) error {
	// will add more validations and faster locking latter
	part, err := NewPartition(id)
	if err != nil {
		// will log error here and lets try 3 times before giving up
		for i := 0; i < int(t.config.PartitionCreationFaliureRetryCnt); i++ {
			tryPart, err := NewPartition(id)
			if err == nil {
				t.partitions = append(t.partitions, tryPart)
				break
			}
			if i == 2 {
				return err
			}
		}
	} else {
		t.partitions = append(t.partitions, part)
	}

	return nil
}

func (t *Topic) extractMetadata() (uint16, error) {
	var topics map[string][]byte
	file, err := os.ReadFile(t.config.AbsDataDir + "/" + t.config.DataDirMetadataFileName)
	if err != nil {
		return 0, err
	}
	if err := json.Unmarshal(file, &topics); err != nil {
		return 0, err
	}
	topicExists := false
	stringId := strconv.Itoa(int(t.id))
	keys := make([]string, 0, len(topics))
	for k := range topics {
		keys = append(keys, k)
	}
	for _, key := range keys {
		if key == stringId {
			topicExists = true
			break
		}
	}
	if !topicExists {
		return 0, ErrTopicDoesntExistInMetadata
	}

	var storedPartCnt struct{ PartitionCnt uint16 }
	if err := json.Unmarshal(topics[stringId], &storedPartCnt); err != nil {
		return 0, err
	}

	return storedPartCnt.PartitionCnt, nil
}

// GetPartition retrieves a partition using its ID.
func (t *Topic) GetPartition(id uint16) (*Partition, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if uint16(len(t.partitions)) <= id {
		return nil, ErrPartitionIdTooLarge
	}

	part := t.partitions[id]
	if part == nil {
		return nil, ErrPartitionNotFound
	}

	return part, nil
}

// getPartition retrieves a partition without acquiring the topic lock.
func (t *Topic) getPartition(id uint16) (*Partition, error) {
	if uint16(len(t.partitions)) <= id {
		return nil, ErrPartitionIdTooLarge
	}

	part := t.partitions[id]
	if part == nil {
		return nil, ErrPartitionNotFound
	}

	return part, nil
}

// AddPartitions increases the topic's total partition count by cntAdded.
func (t *Topic) AddPartitions(cntAdded uint16) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	partitions := make([]*Partition, len(t.partitions)+int(cntAdded))
	for i, _ := range t.partitions {
		partitions[i] = t.partitions[i]
	}
	t.partitions = partitions

	return nil
}

func (t *Topic) Append(partitionID uint16, record []byte) (uint64, error) {
	if t.closed {
		return 0, ErrTopicClosed
	}

	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}

	writtenOffset, err := part.Append(record)
	if err != nil {
		return 0, err
	}

	return writtenOffset, nil
}

func (t *Topic) Read(partitionID uint16, offset uint64) ([]byte, error) {
	if t.closed {
		return nil, ErrTopicClosed
	}

	part, err := t.getPartition(partitionID)
	if err != nil {
		return nil, err
	}

	record, err := part.Read(offset)
	if err != nil {
		return nil, err
	}

	return record, nil
}

func (t *Topic) ID() uint16 {
	return t.id
}

func (t *Topic) Name() string {
	return t.name
}

func (t *Topic) PartitionCount() uint16 {
	t.mu.RLock()
	defer t.mu.Unlock()

	return uint16(len(t.partitions))
}

func (t *Topic) PartitionIDs() []uint16 {
	t.mu.Lock()
	defer t.mu.Unlock()

	ids := make([]uint16, len(t.partitions))
	for i, part := range t.partitions {
		ids[i] = part.id
	}

	return ids
}

func (t *Topic) MaxRecordSize() uint32 {
	return t.maxRecordSize
}

func (t *Topic) LowestOffsetUsed(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}

	lowestOffset, err := part.LowestOffsetUsed()
	if err != nil {
		return 0, err
	}

	return lowestOffset, nil
}

func (t *Topic) HighestOffsetUsed(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}

	highestOffset, err := part.HighestOffsetUsed()
	if err != nil {
		return 0, err
	}

	return highestOffset, nil
}

func (t *Topic) NextOffset(partitionID uint16) (uint64, error) {
	part, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}

	nextOffset, err := part.NextOffset()
	if err != nil {
		return 0, err
	}

	return nextOffset, nil
}

func (t *Topic) Size() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var totalSize uint64
	totalSize = 0
	for _, part := range t.partitions {
		totalSize += part.Size()
	}

	return totalSize
}

func (t *Topic) Sync(partitionId uint16) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	part, err := t.GetPartition(partitionId)
	if err != nil {
		return errors.Join(ErrPartitionSync, err)
	}

	if err := part.Sync(); err != nil {
		// again lets retry
		for i := 0; i < int(t.config.PartitionSyncRetryCnt); i++ {
			err := part.Sync()
			if err == nil {
				return nil
			}
			if i+1 == int(t.config.PartitionSyncRetryCnt) {
				return err
			}
		}
	}

	return nil
}

func (t *Topic) SyncAll() error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var errs []error
	for _, part := range t.partitions {
		err := t.Sync(part.id)
		if err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (t *Topic) Close(partitionId uint16) error {
	if t.closed {
		return ErrTopicClosed
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	part, err := t.GetPartition(partitionId)
	if err != nil {
		return err
	}

	err = part.Close()
	if err != ErrPartionClosed {
		return err
	}

	return nil
}

func (t *Topic) CloseAll() error {
	if t.closed {
		return ErrTopicClosed
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	var errs []error
	for _, part := range t.partitions {
		if err := t.Close(part.id); err != nil {
			if len(errs) == 0 {
				errs = append(errs, ErrTopicPartiallyClosed)
			}
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (t *Topic) Remove(partitionId uint16) error {
	if t.closed {
		return ErrTopicClosed
	}

	t.mu.RLock()         // docs of RLock says to not use it for recursive readlocking will see that latter
	defer t.mu.RUnlock() // i think we are using it recursively :(

	part, err := t.GetPartition(partitionId)
	if err != nil {
		return err
	}

	// a closed part cant be removed and a removed part is closed so our best chance is to ignore it and hope for the best :)
	if err := part.Remove(); err != nil && err != ErrPartionClosed {
		return err
	}

	return nil
}

func (t *Topic) RemoveAll() error {
	if t.closed {
		return ErrTopicClosed
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	var errs []error
	for _, part := range t.partitions {
		if err := part.Close(); err != nil {
			if len(errs) == 0 {
				errs = append(errs, ErrTopicPartiallyRemoved)
			}
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}
