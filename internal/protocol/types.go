package protocol

// API Keys
const (
	APIKeyFetch                   int16 = 1
	APIKeyApiVersions             int16 = 18
	APIKeyDescribeTopicPartitions int16 = 75
)

// Version ranges
const (
	FetchMinVersion                   int16 = 0
	FetchMaxVersion                   int16 = 16
	ApiVersionsMinVersion             int16 = 0
	ApiVersionsMaxVersion             int16 = 4
	DescribeTopicPartitionsMinVersion int16 = 0
	DescribeTopicPartitionsMaxVersion int16 = 0
)
