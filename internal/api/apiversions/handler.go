package apiversions

import "github.com/codecrafters-io/kafka-starter-go/internal/protocol"

// Handle processes an ApiVersions request (API key 18).
func Handle(header protocol.RequestHeader, _ []byte) []byte {
	var errorCode int16
	if header.APIVersion > protocol.ApiVersionsMaxVersion {
		errorCode = protocol.ErrUnsupportedVersion
	}

	rb := protocol.NewResponseBuilder(header.CorrelationID)

	// error_code
	rb.PutInt16(errorCode)

	// api_keys compact array (4 entries)
	rb.PutCompactArrayLen(4)

	// Entry: Produce (key 0, v0–v11)
	rb.PutInt16(protocol.APIKeyProduce)
	rb.PutInt16(protocol.ProduceMinVersion)
	rb.PutInt16(protocol.ProduceMaxVersion)
	rb.TagBuffer()

	// Entry: Fetch (key 1, v0–v16)
	rb.PutInt16(protocol.APIKeyFetch)
	rb.PutInt16(protocol.FetchMinVersion)
	rb.PutInt16(protocol.FetchMaxVersion)
	rb.TagBuffer()

	// Entry: ApiVersions (key 18, v0–v4)
	rb.PutInt16(protocol.APIKeyApiVersions)
	rb.PutInt16(protocol.ApiVersionsMinVersion)
	rb.PutInt16(protocol.ApiVersionsMaxVersion)
	rb.TagBuffer()

	// Entry: DescribeTopicPartitions (key 75, v0–v0)
	rb.PutInt16(protocol.APIKeyDescribeTopicPartitions)
	rb.PutInt16(protocol.DescribeTopicPartitionsMinVersion)
	rb.PutInt16(protocol.DescribeTopicPartitionsMaxVersion)
	rb.TagBuffer()

	// throttle_time_ms
	rb.PutInt32(0)

	// TAG_BUFFER
	rb.TagBuffer()

	return rb.Build()
}
