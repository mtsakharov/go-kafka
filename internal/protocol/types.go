package protocol

// API Keys
const (
	APIKeyProduce                 int16 = 0
	APIKeyFetch                   int16 = 1
	APIKeyApiVersions             int16 = 18
	APIKeyDescribeTopicPartitions int16 = 75
)

// Version ranges
const (
	ProduceMinVersion                 int16 = 0
	ProduceMaxVersion                 int16 = 11
	FetchMinVersion                   int16 = 0
	FetchMaxVersion                   int16 = 16
	ApiVersionsMinVersion             int16 = 0
	ApiVersionsMaxVersion             int16 = 4
	DescribeTopicPartitionsMinVersion int16 = 0
	DescribeTopicPartitionsMaxVersion int16 = 0
)
