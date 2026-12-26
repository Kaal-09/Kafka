package protocol

import "errors"

type ErrorCode uint16

const (
	CodeOK ErrorCode = iota
	CodeUnknownTopic
	CodeUnknownPartition
	CodeOffsetOutOfRange
	CodeInvalidRequest
	CodeInternal
)

var (
	ErrFrameTooLarge = errors.New("protocol: frame too large")
	ErrFrameTooShort = errors.New("protocol: frame too short")
	ErrMalformed     = errors.New("protocol: malformed message")
)
