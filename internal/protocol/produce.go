package protocol

type ProduceRequest struct {
	Topic     string
	Partition int32 // -1 = broker chooses
	Record    Record
}

func (m *ProduceRequest) Encode() []byte {
	var e encoder
	e.str(m.Topic)
	e.i32(m.Partition)
	m.Record.encode(&e)
	return e.buf
}

func DecodeProduceRequest(b []byte) (*ProduceRequest, error) {
	d := decoder{buf: b}
	m := &ProduceRequest{}
	m.Topic = d.str()
	m.Partition = d.i32()
	m.Record.decode(&d)
	if err := d.finish(); err != nil {
		return nil, err
	}
	return m, nil
}

type ProduceResponse struct {
	Code   ErrorCode
	Offset int64
}

func (m *ProduceResponse) Encode() []byte {
	var e encoder
	e.u16(uint16(m.Code))
	e.i64(m.Offset)
	return e.buf
}

func DecodeProduceResponse(b []byte) (*ProduceResponse, error) {
	d := decoder{buf: b}
	m := &ProduceResponse{}
	m.Code = ErrorCode(d.u16())
	m.Offset = d.i64()
	if err := d.finish(); err != nil {
		return nil, err
	}
	return m, nil
}
