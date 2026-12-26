package protocol

type FetchRequest struct {
	Topic     string
	Partition int32
	Offset    int64
	MaxBytes  int32
}

func (m *FetchRequest) Encode() []byte {
	var e encoder
	e.str(m.Topic)
	e.i32(m.Partition)
	e.i64(m.Offset)
	e.i32(m.MaxBytes)
	return e.buf
}

func DecodeFetchRequest(b []byte) (*FetchRequest, error) {
	d := decoder{buf: b}
	m := &FetchRequest{}
	m.Topic = d.str()
	m.Partition = d.i32()
	m.Offset = d.i64()
	m.MaxBytes = d.i32()
	if err := d.finish(); err != nil {
		return nil, err
	}
	return m, nil
}

type FetchedRecord struct {
	Offset int64
	Record Record
}

type FetchResponse struct {
	Code    ErrorCode
	Records []FetchedRecord
}

// smallest possible encoded FetchedRecord: offset 8 + ts 8 + two -1 lengths 4+4
const minFetchedRecordSize = 28

func (m *FetchResponse) Encode() []byte {
	var e encoder
	e.u16(uint16(m.Code))
	e.i32(int32(len(m.Records)))
	for i := range m.Records {
		e.i64(m.Records[i].Offset)
		m.Records[i].Record.encode(&e)
	}
	return e.buf
}

func DecodeFetchResponse(b []byte) (*FetchResponse, error) {
	d := decoder{buf: b}
	m := &FetchResponse{}
	m.Code = ErrorCode(d.u16())
	n := d.i32()
	if d.err == nil && (n < 0 || int(n) > len(d.buf)/minFetchedRecordSize) {
		d.err = ErrMalformed // don't allocate based on an untrusted count
	}
	if d.err == nil && n > 0 {
		m.Records = make([]FetchedRecord, n)
		for i := range m.Records {
			m.Records[i].Offset = d.i64()
			m.Records[i].Record.decode(&d)
		}
	}
	if err := d.finish(); err != nil {
		return nil, err
	}
	return m, nil
}
