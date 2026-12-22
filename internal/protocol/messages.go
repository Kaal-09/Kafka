package protocol

type MsgType byte

const (
	TypeProduceRequest  MsgType = 1
	TypeProduceResponse MsgType = 2
	TypeFetchRequest    MsgType = 3
	TypeFetchResponse   MsgType = 4
)

type ErrorCode uint16

const (
	CodeOK ErrorCode = iota
	CodeUnknownTopic
	CodeUnknownPartition
	CodeOffsetOutOfRange
	CodeInvalidRequest
	CodeInternal
)

// Record is what the log stores. Key == nil means "no key"; an empty
// non-nil Key means "empty key".
type Record struct {
	Timestamp int64
	Key       []byte
	Value     []byte
}

func (r *Record) encode(e *encoder) {
	e.i64(r.Timestamp)
	e.bytes(r.Key)
	e.bytes(r.Value)
}

func (r *Record) decode(d *decoder) {
	r.Timestamp = d.i64()
	r.Key = d.bytes()
	r.Value = d.bytes()
}

// ---- Produce ----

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

// ---- Fetch ----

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
const minFetchedRecordSize = 24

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
