package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, TypeFetchRequest, 42, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	typ, id, body, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if typ != TypeFetchRequest || id != 42 || string(body) != "hello" {
		t.Fatalf("got %v %v %q", typ, id, body)
	}
}

func TestTwoFramesBackToBack(t *testing.T) {
	var buf bytes.Buffer
	WriteFrame(&buf, TypeProduceRequest, 1, []byte("a"))
	WriteFrame(&buf, TypeProduceResponse, 2, []byte("bb"))
	for i, want := range []struct {
		typ  MsgType
		id   uint32
		body string
	}{{TypeProduceRequest, 1, "a"}, {TypeProduceResponse, 2, "bb"}} {
		typ, id, body, err := ReadFrame(&buf)
		if err != nil || typ != want.typ || id != want.id || string(body) != want.body {
			t.Fatalf("frame %d: %v %v %q %v", i, typ, id, body, err)
		}
	}
	if _, _, _, err := ReadFrame(&buf); err != io.EOF {
		t.Fatalf("want io.EOF at clean end, got %v", err)
	}
}

func TestEmptyBodyFrame(t *testing.T) {
	var buf bytes.Buffer
	WriteFrame(&buf, TypeFetchRequest, 7, nil)
	_, id, body, err := ReadFrame(&buf)
	if err != nil || id != 7 || len(body) != 0 {
		t.Fatalf("%v %v %v", id, body, err)
	}
}

func TestTruncatedFrame(t *testing.T) {
	var buf bytes.Buffer
	WriteFrame(&buf, TypeFetchRequest, 1, []byte("hello world"))
	full := buf.Bytes()
	for cut := 1; cut < len(full); cut++ {
		_, _, _, err := ReadFrame(bytes.NewReader(full[:cut]))
		if err == nil {
			t.Fatalf("cut=%d: expected error", cut)
		}
	}
}

func TestOversizedLength(t *testing.T) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], 3_000_000_000)
	_, _, _, err := ReadFrame(bytes.NewReader(b[:]))
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("got %v", err)
	}
	if err := WriteFrame(io.Discard, TypeProduceRequest, 1, make([]byte, MaxFrameSize)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("write: got %v", err)
	}
}

func TestTooShortLength(t *testing.T) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], 2)
	_, _, _, err := ReadFrame(bytes.NewReader(b[:]))
	if !errors.Is(err, ErrFrameTooShort) {
		t.Fatalf("got %v", err)
	}
}

func TestProduceRequestRoundTrip(t *testing.T) {
	cases := []ProduceRequest{
		{Topic: "orders", Partition: -1, Record: Record{Timestamp: 123, Key: []byte("k"), Value: []byte("v")}},
		{Topic: "t", Partition: 3, Record: Record{Timestamp: -5, Key: nil, Value: []byte("v")}}, // no key
		{Topic: "t", Partition: 0, Record: Record{Key: []byte{}, Value: []byte{}}},              // empty key and value
		{Topic: "", Partition: 0, Record: Record{Key: []byte{0, 255, 10}, Value: bytes.Repeat([]byte("x"), 5000)}},
	}
	for i, in := range cases {
		out, err := DecodeProduceRequest(in.Encode())
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if !reflect.DeepEqual(&in, out) {
			t.Fatalf("case %d: got %+v want %+v", i, out, &in)
		}
	}
}

func TestNilKeyVsEmptyKey(t *testing.T) {
	nilKey, _ := DecodeProduceRequest((&ProduceRequest{Topic: "t", Record: Record{Key: nil, Value: []byte("v")}}).Encode())
	emptyKey, _ := DecodeProduceRequest((&ProduceRequest{Topic: "t", Record: Record{Key: []byte{}, Value: []byte("v")}}).Encode())
	if nilKey.Record.Key != nil {
		t.Fatal("nil key came back non-nil")
	}
	if emptyKey.Record.Key == nil || len(emptyKey.Record.Key) != 0 {
		t.Fatal("empty key came back nil or non-empty")
	}
}

func TestProduceResponseRoundTrip(t *testing.T) {
	in := ProduceResponse{Code: CodeUnknownTopic, Offset: 99}
	out, err := DecodeProduceResponse(in.Encode())
	if err != nil || !reflect.DeepEqual(&in, out) {
		t.Fatalf("%+v %v", out, err)
	}
}

func TestFetchRoundTrip(t *testing.T) {
	req := FetchRequest{Topic: "t", Partition: 2, Offset: 1000, MaxBytes: 4096}
	gotReq, err := DecodeFetchRequest(req.Encode())
	if err != nil || !reflect.DeepEqual(&req, gotReq) {
		t.Fatalf("%+v %v", gotReq, err)
	}
	resp := FetchResponse{Code: CodeOK, Records: []FetchedRecord{
		{Offset: 10, Record: Record{Timestamp: 1, Key: []byte("a"), Value: []byte("b")}},
		{Offset: 11, Record: Record{Timestamp: 2, Key: nil, Value: []byte{}}},
	}}
	gotResp, err := DecodeFetchResponse(resp.Encode())
	if err != nil || !reflect.DeepEqual(&resp, gotResp) {
		t.Fatalf("%+v %v", gotResp, err)
	}
	empty, err := DecodeFetchResponse((&FetchResponse{Code: CodeOffsetOutOfRange}).Encode())
	if err != nil || empty.Code != CodeOffsetOutOfRange || len(empty.Records) != 0 {
		t.Fatalf("%+v %v", empty, err)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	good := (&ProduceRequest{Topic: "t", Record: Record{Key: []byte("k"), Value: []byte("v")}}).Encode()
	for cut := 0; cut < len(good); cut++ {
		if _, err := DecodeProduceRequest(good[:cut]); err == nil {
			t.Fatalf("cut=%d: expected error", cut)
		}
	}
	if _, err := DecodeProduceRequest(append(good, 0)); err == nil {
		t.Fatal("trailing byte should fail")
	}
	// hostile record count must not allocate or succeed
	var e encoder
	e.u16(0)
	e.i32(2_000_000_000)
	if _, err := DecodeFetchResponse(e.buf); err == nil {
		t.Fatal("huge count should fail")
	}
}

func FuzzDecoders(f *testing.F) {
	f.Add((&ProduceRequest{Topic: "t", Record: Record{Key: []byte("k"), Value: []byte("v")}}).Encode())
	f.Fuzz(func(t *testing.T, b []byte) {
		DecodeProduceRequest(b)
		DecodeProduceResponse(b)
		DecodeFetchRequest(b)
		DecodeFetchResponse(b)
	})
}
