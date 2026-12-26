package broker

import "github.com/Kaal-09/Kafka/internal/log"

type Partition struct {
	id         uint16
	storageDir string
	log        *log.Log
}
