package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/Kaal-09/Kafka/internal/log"
)

const maxRecordSize = 1 << 20

var topicNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

type Broker struct {
	mu     sync.RWMutex
	cfg    Config
	logCfg log.Config
	topics map[string]*Topic
	nextID uint16
	closed bool
	logger *slog.Logger
}

type topicMeta struct {
	Name         string
	PartitionCnt uint16
}

func NewBroker(cfg Config, logCfg log.Config) (*Broker, error) {
	absDir, err := filepath.Abs(cfg.RelDataDir)
	if err != nil {
		return nil, fmt.Errorf("broker: resolve data dir %q: %w", cfg.RelDataDir, err)
	}
	cfg.AbsDataDir = absDir
	b := &Broker{
		cfg:    cfg,
		logCfg: logCfg,
		topics: make(map[string]*Topic),
		nextID: 1,
		closed: false,
		logger: slog.Default(),
	}
	err = os.MkdirAll(absDir, 0755)

	if err != nil {
		return nil, fmt.Errorf("broker: create data dir %q: %w", absDir, err)
	}
	data, err := os.ReadFile(filepath.Join(absDir, cfg.DataDirMetadataFileName))
	if errors.Is(err, os.ErrNotExist) {
		return b, nil
	}
	if err != nil {
		return nil, fmt.Errorf("broker: read metadata: %w", err)
	}
	if len(data) == 0 {
		return b, nil
	}
	var stored map[uint16]topicMeta
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("broker: parse metadata: %w", err)
	}
	for id, meta := range stored {
		topic, err := NewTopic(
			id,
			meta.Name,
			filepath.Join(absDir, meta.Name),
			meta.PartitionCnt,
			maxRecordSize, // max record size: 1 MiB
			logCfg,
			cfg,   // has AbsDataDir set
			false, // hardSet
		)
		if err != nil {
			return nil, fmt.Errorf("broker: open topic %q: %w", meta.Name, err)
		}
		b.topics[meta.Name] = topic
		if id >= b.nextID {
			b.nextID = id + 1
		}
	}
	return b, nil
}

func (b *Broker) saveMetadataLocked() error {
	stored := make(map[uint16]topicMeta)
	for _, topic := range b.topics {
		// name  -> string
		// topic -> *Topic
		var meta topicMeta
		meta.Name = topic.name
		meta.PartitionCnt = topic.PartitionCount()
		stored[topic.id] = meta
	}
	out, err := json.MarshalIndent(stored, "", "  ")
	if err != nil {
		return fmt.Errorf("broker: encode metadata: %w", err)
	}
	f, err := os.CreateTemp(b.cfg.AbsDataDir, "metadata-*.tmp") // * becomes a random string
	if err != nil {
		return fmt.Errorf("broker: create temp metadata file: %w", err)
	}
	defer os.Remove(f.Name())
	defer f.Close()
	_, err = f.Write(out)
	if err != nil {
		return fmt.Errorf("broker: write temp metadata: %w", err)
	}
	err = f.Sync()
	if err != nil {
		return fmt.Errorf("broker: sync temp metadata: %w", err)
	}
	err = f.Close()
	if err != nil {
		return fmt.Errorf("broker: close temp metadata: %w", err)
	}
	err = os.Rename(f.Name(), filepath.Join(b.cfg.AbsDataDir, b.cfg.DataDirMetadataFileName))
	if err != nil {
		return fmt.Errorf("broker: replace metadata file: %w", err)
	}
	return nil
}

func (b *Broker) CreateTopic(name string, partitionCnt uint16) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return fmt.Errorf("Broker: closed for create topic")
	}
	if name == "." || name == ".." || !topicNamePattern.MatchString(name) {
		return ErrInvalidTopicName
	}
	if _, ok := b.topics[name]; ok {
		return ErrTopicExists
	}
	topic, err := NewTopic(
		b.nextID,
		name,
		filepath.Join(b.cfg.AbsDataDir, name),
		partitionCnt,
		maxRecordSize, // max record size: 1 MiB
		b.logCfg,
		b.cfg, // has AbsDataDir set
		false, // hardSet
	)
	if err != nil {
		return err
	}
	b.topics[name] = topic
	b.nextID++
	if err := b.saveMetadataLocked(); err != nil {
		delete(b.topics, name)
		b.nextID--
		cleanupErr := errors.Join(
			topic.RemoveAll(),
			os.RemoveAll(filepath.Join(b.cfg.AbsDataDir, name)),
		)
		return fmt.Errorf("broker: create topic %q: %w", name, errors.Join(err, cleanupErr))
	}
	return nil
}
