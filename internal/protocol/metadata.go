package protocol

type MetadataRequest struct {
	Topics []string
}

func (m *MetadataRequest) EncodeMetadataRequest() []byte {
	var e encoder

	e.i32(int32(len(m.Topics)))

	for _, topic := range m.Topics {
		e.str(topic)
	}

	return e.buf
}

func DecodeMetadataRequest(b []byte) (*MetadataRequest, error) {
	d := decoder{buf: b}
	m := &MetadataRequest{}

	n := d.i32()

	if d.err == nil && (n < 0 || int(n) > len(d.buf)/2) {
		d.err = ErrMalformed
	}

	if d.err == nil && n > 0 {
		m.Topics = make([]string, n)

		for i := range m.Topics {
			m.Topics[i] = d.str()
		}
	}

	if err := d.finish(); err != nil {
		return nil, err
	}

	return m, nil
}

type BrokerMetadata struct {
	ID   int32
	Host string
	Port int32
}

type PartitionMetadata struct {
	Code     ErrorCode
	ID       int32
	Leader   int32
	Replicas []int32
	ISR      []int32
}

type TopicMetadata struct {
	Code       ErrorCode
	Name       string
	Partitions []PartitionMetadata
}

type MetadataResponse struct {
	Brokers []BrokerMetadata
	Topics  []TopicMetadata
}
