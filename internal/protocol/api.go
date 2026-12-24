package protocol

type APIKey byte

const (
	APIProduceRequest   APIKey = 1
	APIProduceResponse  APIKey = 2
	APIFetchRequest     APIKey = 3
	APIFetchResponse    APIKey = 4
	APIMetaDataRequest  APIKey = 5
	APIMetaDataResponse APIKey = 6
)
