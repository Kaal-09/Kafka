package log

import (
	"errors"
	"math"
)

var ErrInvalidConfig = errors.New("log: invalid config")

// Config holds the limits that decide when a segment is "full".
type Config struct {
	// MaxStoreBytes is the size at which a segment stops accepting records.
	// Must be <= MaxUint32 because index positions are stored as uint32.
	MaxStoreBytes uint64
	// MaxIndexBytes caps the index file; it holds MaxIndexBytes/8 records.
	MaxIndexBytes uint64
	// InitialOffset is the offset of the very first record in a new log.
	InitialOffset uint64
}

func (c Config) validate() error {
	if c.MaxStoreBytes == 0 || c.MaxStoreBytes > math.MaxUint32 {
		return ErrInvalidConfig
	}
	if c.MaxIndexBytes < entWidth {
		return ErrInvalidConfig
	}
	return nil
}

// DefaultConfig returns sensible defaults: 1 GiB store, 10 MiB index.
func DefaultConfig() Config {
	return Config{
		MaxStoreBytes: 1 << 30,
		MaxIndexBytes: 10 << 20,
	}
}
