package log

import (
	"os"
	"path/filepath"
	"testing"
)

var (
	write = []byte("hello world")
	width = uint64(len(write)) + lenWidth // 11 + 8 = 19
)

func openFile(t *testing.T, name string) *os.File {
	t.Helper()
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestStoreAppendRead(t *testing.T) {
	name := filepath.Join(t.TempDir(), "store_test")

	s, err := newStore(openFile(t, name))
	if err != nil {
		t.Fatal(err)
	}

	appendThree(t, s)
	readThree(t, s)

	// Close, then reopen the same file: data must still be there.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = newStore(openFile(t, name))
	if err != nil {
		t.Fatal(err)
	}
	if s.size != 3*width {
		t.Fatalf("after reopen: got size %d, want %d", s.size, 3*width)
	}
	readThree(t, s)

	// Appending after reopen should continue at the end, not overwrite.
	n, pos, err := s.Append(write)
	if err != nil {
		t.Fatal(err)
	}
	if pos != 3*width || n != width {
		t.Fatalf("append after reopen: got pos=%d n=%d, want pos=%d n=%d", pos, n, 3*width, width)
	}
	got, err := s.Read(pos)
	if err != nil || string(got) != string(write) {
		t.Fatalf("read after reopen-append: got %q, err %v", got, err)
	}
	s.Close()
}

func TestStoreReadBadPos(t *testing.T) {
	name := filepath.Join(t.TempDir(), "store_test")
	s, err := newStore(openFile(t, name))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	appendThree(t, s)

	// Past the end of the file.
	if _, err := s.Read(1000); err == nil {
		t.Fatal("expected error reading past end, got nil")
	}
	// Middle of a record: not a valid boundary.
	if _, err := s.Read(5); err == nil {
		t.Fatal("expected error reading from mid-record pos, got nil")
	}
}

func appendThree(t *testing.T, s *store) {
	t.Helper()
	for i := uint64(1); i <= 3; i++ {
		n, pos, err := s.Append(write)
		if err != nil {
			t.Fatal(err)
		}
		if pos+n != width*i {
			t.Fatalf("append %d: pos=%d n=%d, want pos+n=%d", i, pos, n, width*i)
		}
	}
}

func readThree(t *testing.T, s *store) {
	t.Helper()
	var pos uint64
	for i := 0; i < 3; i++ {
		got, err := s.Read(pos)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(write) {
			t.Fatalf("read at pos %d: got %q, want %q", pos, got, write)
		}
		pos += width
	}
}
