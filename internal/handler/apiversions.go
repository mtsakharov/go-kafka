package handler

import "github.com/mtsakharov/go-kafka/internal/protocol"

// HandleApiVersions processes an ApiVersions request (API key 18).
func HandleApiVersions(header protocol.RequestHeader, _ []byte) []byte {
	var errorCode int16
	if header.APIVersion > protocol.ApiVersionsMaxVersion {
		errorCode = protocol.ErrUnsupportedVersion
	}

	rb := protocol.NewResponseBuilder(header.CorrelationID)

	rb.PutInt16(errorCode)
	rb.PutCompactArrayLen(5) // 5 supported API keys

	rb.PutInt16(protocol.APIKeyProduce)
	rb.PutInt16(protocol.ProduceMinVersion)
	rb.PutInt16(protocol.ProduceMaxVersion)
	rb.TagBuffer()

	rb.PutInt16(protocol.APIKeyFetch)
	rb.PutInt16(protocol.FetchMinVersion)
	rb.PutInt16(protocol.FetchMaxVersion)
	rb.TagBuffer()

	rb.PutInt16(protocol.APIKeyApiVersions)
	rb.PutInt16(protocol.ApiVersionsMinVersion)
	rb.PutInt16(protocol.ApiVersionsMaxVersion)
	rb.TagBuffer()

	rb.PutInt16(protocol.APIKeyCreateTopics)
	rb.PutInt16(protocol.CreateTopicsMinVersion)
	rb.PutInt16(protocol.CreateTopicsMaxVersion)
	rb.TagBuffer()

	rb.PutInt16(protocol.APIKeyDescribeTopicPartitions)
	rb.PutInt16(protocol.DescribeTopicPartitionsMinVersion)
	rb.PutInt16(protocol.DescribeTopicPartitionsMaxVersion)
	rb.TagBuffer()

	rb.PutInt32(0) // throttle_time_ms
	rb.TagBuffer()

	return rb.Build()
}
