package describetopicpartitions

import (
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// Handle processes a DescribeTopicPartitions request (API key 75).
func Handle(header protocol.RequestHeader, payload []byte) []byte {
	clientID, bodyOffset := protocol.ParseFlexibleHeader(payload)
	fmt.Printf("Client ID: %s\n", clientID)

	offset := bodyOffset
	fmt.Printf("Request body starts at offset %d\n", offset)
	fmt.Printf("Bytes: % x\n", payload[offset:])

	// topics compact array
	topicCount, newOffset := protocol.ParseCompactArrayLen(payload, offset)
	offset = newOffset
	fmt.Printf("Topic count: %d\n", topicCount)

	// First topic name
	topicName, newOffset2 := protocol.ParseCompactString(payload, offset)
	offset = newOffset2
	fmt.Printf("Topic name: '%s'\n", topicName)

	// Build response
	rb := protocol.NewResponseBuilder(header.CorrelationID)

	// Response header v1 TAG_BUFFER
	rb.TagBuffer()

	// throttle_time_ms
	rb.PutInt32(0)

	// topics compact array (1 element)
	rb.PutCompactArrayLen(1)

	// --- Topic entry ---
	rb.PutInt16(protocol.ErrUnknownTopicOrPartition) // error_code
	rb.PutCompactString(topicName)                    // topic_name
	rb.PutBytes(make([]byte, 16))                     // topic_id (16 zero bytes)
	rb.PutByte(0x00)                                  // is_internal
	rb.PutCompactArrayLen(0)                          // partitions (empty)
	rb.PutInt32(0)                                    // topic_authorized_operations
	rb.TagBuffer()                                    // TAG_BUFFER for topic

	// next_cursor (null)
	rb.PutByte(0xff)

	// TAG_BUFFER for response
	rb.TagBuffer()

	response := rb.Build()
	fmt.Printf("Sending response: %d bytes\n", len(response))
	fmt.Printf("Response hex: % x\n", response)

	return response
}
