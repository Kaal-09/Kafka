package protocol

type ErrorCode uint16

const (
	CodeOK ErrorCode = iota
	CodeUnknownTopic
	CodeUnknownPartition
	CodeOffsetOutOfRange
	CodeInvalidRequest
	CodeInternal
)
