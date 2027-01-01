package broker

import (
	"errors"
	"testing"

	"github.com/Kaal-09/Kafka/internal/log"
)

// openBroker starts a broker on dir and closes its topics when the test ends.
func openBroker(t *testing.T, dir string) *Broker {
	t.Helper()

	cfg := DefaultConfig()
	cfg.RelDataDir = dir

	b, err := NewBroker(cfg, log.DefaultConfig())
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() {
		for _, topic := range b.topics {
			_ = topic.CloseAll()
		}
	})
	return b
}

func createTopic(t *testing.T, b *Broker, name string, partitions uint16) {
	t.Helper()
	if err := b.CreateTopic(name, partitions); err != nil {
		t.Fatalf("CreateTopic(%q): %v", name, err)
	}
}

func TestCreateTopicPartitionCount(t *testing.T) {
	tests := []struct {
		name  string
		asked uint16
		want  uint16
	}{
		{name: "explicit", asked: 5, want: 5},
		{name: "default", asked: 0, want: DefaultConfig().DefaultPartitionCnt},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := openBroker(t, t.TempDir())
			createTopic(t, b, "orders", tt.asked)

			if got := b.topics["orders"].PartitionCount(); got != tt.want {
				t.Errorf("partition count = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestCreateTopicRejectsBadNames(t *testing.T) {
	b := openBroker(t, t.TempDir())

	for _, name := range []string{"", ".", "..", "../x", "a/b", "has space"} {
		if err := b.CreateTopic(name, 1); !errors.Is(err, ErrInvalidTopicName) {
			t.Errorf("CreateTopic(%q) = %v, want ErrInvalidTopicName", name, err)
		}
	}
}

func TestCreateTopicRejectsDuplicate(t *testing.T) {
	b := openBroker(t, t.TempDir())
	createTopic(t, b, "orders", 1)

	if err := b.CreateTopic("orders", 1); !errors.Is(err, ErrTopicExists) {
		t.Errorf("second CreateTopic = %v, want ErrTopicExists", err)
	}
}

func TestTopicsSurviveRestart(t *testing.T) {
	dir := t.TempDir()

	first := openBroker(t, dir)
	createTopic(t, first, "orders", 3)
	createTopic(t, first, "payments", 4)
	for _, topic := range first.topics {
		// Logged rather than fatal: see the note about segment.Close.
		if err := topic.CloseAll(); err != nil {
			t.Logf("CloseAll(%s): %v", topic.Name(), err)
		}
	}

	second := openBroker(t, dir)

	for name, want := range map[string]uint16{"orders": 3, "payments": 4} {
		topic, ok := second.topics[name]
		if !ok {
			t.Fatalf("topic %q missing after restart", name)
		}
		if got := topic.PartitionCount(); got != want {
			t.Errorf("%s: partition count = %d, want %d", name, got, want)
		}
	}

	createTopic(t, second, "refunds", 1)
	if got := second.topics["refunds"].ID(); got != 3 {
		t.Errorf("new topic ID = %d, want 3", got)
	}
}
