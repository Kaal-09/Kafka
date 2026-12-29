package client

// Fetcher is what the consumer needs from a broker.
type Fetcher interface {
	Fetch(topic string, partition uint16, offset uint64, max int) ([][]byte, error)
	Commit(group, topic string, partition uint16, next uint64) error
	Committed(group, topic string, partition uint16) (uint64, error)
}

// Consumer reads one partition. It is not safe for concurrent use.
type Consumer struct {
	broker    Fetcher
	group     string
	topic     string
	partition uint16
	position  uint64 // next offset to read
}

func NewConsumer(b Fetcher, group, topic string, partition uint16) (*Consumer, error) {
	pos, err := b.Committed(group, topic, partition)
	if err != nil {
		return nil, err
	}
	return &Consumer{broker: b, group: group, topic: topic, partition: partition, position: pos}, nil
}

// Poll returns the next records and advances the position.
func (c *Consumer) Poll(max int) ([][]byte, error) {
	recs, err := c.broker.Fetch(c.topic, c.partition, c.position, max)
	if err != nil {
		return nil, err
	}
	c.position += uint64(len(recs))
	return recs, nil
}

// Commit saves the position. Call it after processing the polled records.
func (c *Consumer) Commit() error {
	return c.broker.Commit(c.group, c.topic, c.partition, c.position)
}

// Seek moves the position without committing it.
func (c *Consumer) Seek(offset uint64) {
	c.position = offset
}
