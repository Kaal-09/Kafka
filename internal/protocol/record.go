package protocol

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
