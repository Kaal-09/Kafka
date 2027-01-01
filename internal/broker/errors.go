package broker

import (
	"errors"
	"fmt"
)

var (
	ErrPartionClosed    = errors.New("partition: closed")
	ErrOffsetOutOfRange = errors.New("partition: offset out of range")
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
	ErrPartitionSyncFaliure       = errors.New("topic: cant sync the partition")
	ErrTopicPartiallyClosed       = errors.New("topic: not all partitions are nesessarily closed")
	ErrTopicPartiallyRemoved      = errors.New("topic: not all partitions may be removed")
	ErrPartitionOpen              = errors.New("topic: error encountered in opening the partition, partition may be opened successfully on retry")
	ErrPartitionOpenSucess        = errors.New("topic: parition opened successfully")
	ErrPartitionSync              = errors.New("topic: error occured in syncing partition, it may be synced on retry")
	ErrPartitionSyncSuccess       = errors.New("topic: partition synced successfully")
	ErrTopicExists                = errors.New("topic: Topic already exists")
)

func errPartitionOpen(partitionID uint16) error {
	return fmt.Errorf("%w (partition id: %d)", ErrPartitionOpen, partitionID)
}

func errPartitionSyncFaliure(partitionId uint16) error {
	return fmt.Errorf("%w (partition id: %d)", ErrPartitionSyncFaliure, partitionId)
}

func errPartitionSync(partitionId uint16) error {
	return fmt.Errorf("%w (partition id: %d)", ErrPartitionSync, partitionId)
}
