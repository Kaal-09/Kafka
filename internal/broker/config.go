package broker

import (
	"encoding/json"
	"os"
)

type Config struct {
	RelDataDir                       string
	AbsDataDir                       string
	DataDirMetadataFileName          string
	DefaultPartitionCnt              uint16
	PartitionCreationFaliureRetryCnt byte
	PartitionSyncRetryCnt            byte
}

func DefaultConfig() Config {
	return Config{
		RelDataDir:                       "data",
		DefaultPartitionCnt:              3,
		DataDirMetadataFileName:          "metadata.json",
		PartitionCreationFaliureRetryCnt: 3,
		PartitionSyncRetryCnt:            3,
	}
}

func SetUpConfig() (Config, error) {
	file, err := os.ReadFile("config.json")
	if err != nil { // need to implement logging also
		return DefaultConfig(), err
	}

	var cfg Config
	if err := json.Unmarshal(file, &cfg); err != nil {
		return DefaultConfig(), err
	}

	return cfg, nil
}
