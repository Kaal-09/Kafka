package log

import (
	"os"
	"sync"
)

const maxIdxSize = 1024

type segment struct {
	*os.File
	mu       sync.Mutex
	indexPtr *index
	storePtr *store
}

func newSegment(idxFile *os.File, strFile *os.File) (*segment, error) {
	idx, err := newIndex(idxFile, maxIdxSize)
	if err != nil {
		return nil, err
	}

	str, err := newStore(strFile)
	if err != nil {
		return nil, err
	}

	return &segment{
		indexPtr: idx,
		storePtr: str,
	}, nil
}
