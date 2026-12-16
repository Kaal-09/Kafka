package log

import (
	"errors"
	"os"
	"testing"
)

func testConfig(maxStore, maxIndex uint64) Config {
	return Config{MaxStoreBytes: maxStore, MaxIndexBytes: maxIndex}
}

func TestSegmentAppendRead(t *testing.T) {
	dir := t.TempDir()
	const base = 16 // non-zero, to prove the offset translation works
	s, err := newSegment(dir, base, testConfig(1<<20, entWidth*3))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	records := [][]byte{[]byte("hi"), []byte("hello world"), []byte("abc")}
	for i, r := range records {
		off, err := s.Append(r)
		if err != nil {
			t.Fatal(err)
		}
		if off != base+uint64(i) {
			t.Fatalf("append %d: got offset %d, want %d", i, off, base+uint64(i))
		}
	}

	for i, want := range records {
		got, err := s.Read(base + uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Fatalf("offset %d: got %q, want %q", base+i, got, want)
		}
	}

	// Index holds 3 rows, so the segment is now full.
	if !s.IsMaxed() {
		t.Fatal("expected segment to be maxed after filling the index")
	}
	if _, err := s.Append([]byte("one too many")); !errors.Is(err, ErrSegmentFull) {
		t.Fatalf("expected ErrSegmentFull, got %v", err)
	}
}

func TestSegmentReadOutOfRange(t *testing.T) {
	s, err := newSegment(t.TempDir(), 16, testConfig(1<<20, 1024))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Append([]byte("x")); err != nil {
		t.Fatal(err)
	}

	for _, off := range []uint64{0, 15, 17, 1000} { // below base, or >= nextOffset
		if _, err := s.Read(off); !errors.Is(err, ErrOffsetInvalid) {
			t.Fatalf("Read(%d): expected ErrOffsetInvalid, got %v", off, err)
		}
	}
}

func TestSegmentReopenRecoversNextOffset(t *testing.T) {
	dir := t.TempDir()
	c := testConfig(1<<20, 1024)

	s, err := newSegment(dir, 100, c)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{"a", "bb", "ccc"} {
		if _, err := s.Append([]byte(r)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = newSegment(dir, 100, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if s.NextOffset() != 103 {
		t.Fatalf("recovered nextOffset = %d, want 103", s.NextOffset())
	}
	got, err := s.Read(101)
	if err != nil || string(got) != "bb" {
		t.Fatalf("Read(101) after reopen: %q, %v", got, err)
	}
	off, err := s.Append([]byte("dddd"))
	if err != nil || off != 103 {
		t.Fatalf("append after reopen: offset %d, err %v (want 103)", off, err)
	}
	got, err = s.Read(103)
	if err != nil || string(got) != "dddd" {
		t.Fatalf("Read(103): %q, %v", got, err)
	}
}

func TestSegmentMaxedByStoreSize(t *testing.T) {
	// 19-byte records (8 header + 11 payload); cap the store at 30 bytes.
	s, err := newSegment(t.TempDir(), 0, testConfig(30, 1024))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	payload := []byte("hello world")
	for i := 0; i < 2; i++ { // 19 < 30 OK, then 38 >= 30 maxed
		if s.IsMaxed() {
			t.Fatalf("maxed too early before append %d", i)
		}
		if _, err := s.Append(payload); err != nil {
			t.Fatal(err)
		}
	}
	if !s.IsMaxed() {
		t.Fatal("expected maxed by store size")
	}
}

func TestSegmentRemove(t *testing.T) {
	dir := t.TempDir()
	s, err := newSegment(dir, 0, testConfig(1<<20, 1024))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("expected no files left, got %d", len(entries))
	}
}

func TestSegmentInvalidConfig(t *testing.T) {
	if _, err := newSegment(t.TempDir(), 0, Config{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}
