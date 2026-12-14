package log

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.index")

	f, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_RDWR,
		0644,
	)
	if err != nil {
		t.Fatal(err)
	}

	idx, err := newIndex(f, 1024)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}

	defer func() {
		if err := idx.Close(); err != nil {
			t.Error(err)
		}
	}()

	positions := []uint64{0, 13, 26, 39, 64}

	for off, pos := range positions {
		err := idx.Write(uint32(off), pos)
		if err != nil {
			t.Fatal(err)
		}
	}

	for i, expected := range positions {
		off, pos, err := idx.Read(uint32(i))
		if err != nil {
			t.Fatal(err)
		}

		if off != uint32(i) || pos != expected {
			t.Fatalf(
				"expected (%d, %d), got (%d, %d)",
				i, expected, off, pos,
			)
		}
	}

	if idx.Entries() != uint64(len(positions)) {
		t.Fatal("incorrect number of entries")
	}

	_, _, err = idx.Read(100)

	if !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("unexpected error: %v", err)
	}

	err = idx.Write(100, 200)

	if !errors.Is(err, ErrInvalidOffset) {
		t.Fatalf("unexpected error: %v", err)
	}
}
