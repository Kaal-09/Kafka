package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	// MaxFrameSize bounds the bytes after the 4-byte length prefix.
	MaxFrameSize = 1 << 20 // 1 MiB
	headerSize   = 5       // 1 type byte + 4 request ID bytes
)

var (
	ErrFrameTooLarge = errors.New("protocol: frame too large")
	ErrFrameTooShort = errors.New("protocol: frame too short")
	ErrMalformed     = errors.New("protocol: malformed message")
)

// WriteFrame writes: [4-byte length][1-byte type][4-byte request ID][body].
// The length counts everything after itself (1 + 4 + len(body)).
func WriteFrame(w io.Writer, t MsgType, id uint32, body []byte) error {
	n := headerSize + len(body)
	if n > MaxFrameSize {
		return ErrFrameTooLarge
	}
	buf := make([]byte, 4+n)
	binary.BigEndian.PutUint32(buf[0:4], uint32(n))
	buf[4] = byte(t)
	binary.BigEndian.PutUint32(buf[5:9], id)
	copy(buf[9:], body)
	_, err := w.Write(buf) // one Write so frames can't interleave
	return err
}

// ReadFrame reads exactly one frame. It returns io.EOF only if the stream
// ended cleanly before any byte of a new frame.
func ReadFrame(r io.Reader) (MsgType, uint32, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, 0, nil, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n < headerSize {
		return 0, 0, nil, ErrFrameTooShort
	}
	if n > MaxFrameSize {
		return 0, 0, nil, ErrFrameTooLarge // reject before allocating
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, 0, nil, err
	}
	return MsgType(buf[0]), binary.BigEndian.Uint32(buf[1:5]), buf[5:], nil
}

// ---- primitive encoding ----

type encoder struct{ buf []byte }

func (e *encoder) u16(v uint16) { e.buf = binary.BigEndian.AppendUint16(e.buf, v) }
func (e *encoder) i32(v int32)  { e.buf = binary.BigEndian.AppendUint32(e.buf, uint32(v)) }
func (e *encoder) i64(v int64)  { e.buf = binary.BigEndian.AppendUint64(e.buf, uint64(v)) }

// str: 2-byte length, then bytes.
func (e *encoder) str(s string) {
	e.u16(uint16(len(s)))
	e.buf = append(e.buf, s...)
}

// bytes: 4-byte signed length (-1 = nil), then bytes.
func (e *encoder) bytes(b []byte) {
	if b == nil {
		e.i32(-1)
		return
	}
	e.i32(int32(len(b)))
	e.buf = append(e.buf, b...)
}

// decoder keeps the first error; later reads become no-ops, so callers
// check d.err once at the end instead of after every field.
type decoder struct {
	buf []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > len(d.buf) {
		d.err = ErrMalformed
		return nil
	}
	b := d.buf[:n]
	d.buf = d.buf[n:]
	return b
}

func (d *decoder) u16() uint16 {
	b := d.take(2)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}

func (d *decoder) i32() int32 {
	b := d.take(4)
	if b == nil {
		return 0
	}
	return int32(binary.BigEndian.Uint32(b))
}

func (d *decoder) i64() int64 {
	b := d.take(8)
	if b == nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

func (d *decoder) str() string {
	return string(d.take(int(d.u16())))
}

func (d *decoder) bytes() []byte {
	n := d.i32()
	if d.err != nil || n == -1 {
		return nil // nil means "absent"
	}
	b := d.take(int(n))
	if d.err != nil {
		return nil
	}
	out := make([]byte, len(b)) // non-nil even when empty; copy so we don't alias the frame
	copy(out, b)
	return out
}

// finish reports an error if decoding failed or bytes are left over.
func (d *decoder) finish() error {
	if d.err != nil {
		return d.err
	}
	if len(d.buf) != 0 {
		return ErrMalformed
	}
	return nil
}
