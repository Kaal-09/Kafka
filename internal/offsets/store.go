// Package offsets keeps committed consumer offsets on the broker.
package offsets

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"
)

type Store struct {
	mu   sync.Mutex
	path string
	data map[string]uint64
}

func Open(path string) (*Store, error) {
	s := &Store{path: path, data: map[string]uint64{}}

	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &s.data); err != nil {
		return nil, fmt.Errorf("offsets: corrupt file: %w", err)
	}
	return s, nil
}

func key(group, topic string, partition uint16) string {
	return fmt.Sprintf("%q/%q/%d", group, topic, partition)
}

// Committed returns the next offset to read, or 0 if nothing was committed.
func (s *Store) Committed(group, topic string, partition uint16) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[key(group, topic, partition)], nil
}

func (s *Store) Commit(group, topic string, partition uint16, next uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := key(group, topic, partition)
	old, existed := s.data[k]
	s.data[k] = next

	if err := s.save(); err != nil {
		// keep memory in step with disk
		if existed {
			s.data[k] = old
		} else {
			delete(s.data, k)
		}
		return err
	}
	return nil
}

// save writes a temp file, syncs it, then renames it over the old one.
func (s *Store) save() error {
	b, err := json.Marshal(s.data)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
