package broker

type Topic struct {
	id            uint16
	name          string
	paritionCnt   uint16
	partitions    []*Partition
	maxRecordSize uint32
}
