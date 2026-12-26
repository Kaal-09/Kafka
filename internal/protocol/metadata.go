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

func (m *MetadataResponse) EncodeMetadataResponse() []byte {
	var e encoder

	e.i32(int32(len(m.Brokers)))
	for _, broker := range m.Brokers {
		e.i32(broker.ID)
		e.str(broker.Host)
		e.i32(broker.Port)
	}

	e.i32(int32(len(m.Topics)))
	for _, topic := range m.Topics {
		e.u16(uint16(topic.Code))
		e.str(topic.Name)

		e.i32(int32(len(topic.Partitions)))
		for _, partition := range topic.Partitions {
			e.u16(uint16(partition.Code))
			e.i32(partition.ID)
			e.i32(partition.Leader)
			e.i32(int32(len(partition.Replicas)))
			for _, replica := range partition.Replicas {
				e.i32(replica)
			}
			e.i32(int32(len(partition.ISR)))
			for _, replica := range partition.ISR {
				e.i32(replica)
			}
		}
	}

	return e.buf
}

// will add error handeling here latter
func DecodeMetadataResponse(b []byte) (*MetadataResponse, error) {
	d := decoder{buf: b}
	m := &MetadataResponse{}

	nBrok := d.i32()
	for i := 0; int32(i) < nBrok; i++ {
		m.Brokers = append(m.Brokers, BrokerMetadata{
			d.i32(), d.str(), d.i32(),
		})
	}

	nTopics := d.i32()
	for i := 0; int32(i) < nTopics; i++ {
		topicMeta := TopicMetadata{}
		topicMeta.Code = ErrorCode(d.u16())
		topicMeta.Name = d.str()

		nParts := d.i32()
		for j := 0; int32(j) < nParts; j++ {
			partMeta := PartitionMetadata{}
			partMeta.Code = ErrorCode(d.u16())
			partMeta.ID = d.i32()
			partMeta.Leader = d.i32()
			nReplica := d.i32()
			for k := 0; int32(k) < nReplica; k++ {
				partMeta.Replicas = append(partMeta.Replicas, d.i32())
			}
			nISR := d.i32()
			for k := 0; int32(k) < nISR; k++ {
				partMeta.ISR = append(partMeta.ISR, d.i32())
			}

			topicMeta.Partitions = append(topicMeta.Partitions, partMeta)
		}

		m.Topics = append(m.Topics, topicMeta)
	}

	return m, nil
}
