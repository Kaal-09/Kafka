package protocol

type Header struct {
	Key   string
	Value []byte
}

type Record struct {
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []Header
}

const minHeaderSize = 6

func (r *Record) encode(e *encoder) {
	e.i64(r.Timestamp)
	e.bytes(r.Key)
	e.bytes(r.Value)

	for _, header := range r.Headers {
		e.str(header.Key)
		e.bytes(header.Value)
	}
}

func (r *Record) decode(d *decoder) {
	r.Timestamp = d.i64()
	r.Key = d.bytes()
	r.Value = d.bytes()

	n := d.i32()
	if d.err != nil {
		return
	}
	if n < 0 || int(n) > len(d.buf)/minHeaderSize {
		d.err = ErrMalformed
		return
	}

	r.Headers = nil
	if n == 0 {
		return
	}
	r.Headers = make([]Header, n)
	for i := range r.Headers {
		r.Headers[i].Key = d.str()
		r.Headers[i].Value = d.bytes()

		if d.err != nil {
			return
		}
	}
}
