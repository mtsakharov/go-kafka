package fetch

import (
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// Handle processes a Fetch request (API key 1).
func Handle(header protocol.RequestHeader, payload []byte) []byte {
	_, bodyOffset := protocol.ParseFlexibleHeader(payload)
	offset := bodyOffset

	// Skip fixed request fields:
	// max_wait_ms(4) + min_bytes(4) + max_bytes(4) + isolation_level(1)
	// + session_id(4) + session_epoch(4) = 21 bytes
	offset += 21

	// topics: COMPACT_ARRAY
	topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
	fmt.Printf("[fetch] topic count: %d\n", topicCount)

	topicIDs := make([][16]byte, 0, topicCount)

	for i := 0; i < topicCount; i++ {
		// topic_id: UUID (16 bytes)
		var topicID [16]byte
		copy(topicID[:], payload[offset:offset+16])
		offset += 16
		fmt.Printf("[fetch] topic_id: %x\n", topicID)

		// partitions: COMPACT_ARRAY — each entry is 33 bytes + TAG_BUFFER
		// partition(4) + leader_epoch(4) + fetch_offset(8) +
		// last_fetched_epoch(4) + log_start_offset(8) + max_bytes(4) + TAG_BUFFER(1)
		partCount, newOff := protocol.ParseCompactArrayLen(payload, offset)
		offset = newOff
		offset += partCount * 33 // skip all partition entries

		offset++ // TAG_BUFFER for topic

		topicIDs = append(topicIDs, topicID)
	}

	// Build response
	rb := protocol.NewResponseBuilder(header.CorrelationID)
	rb.TagBuffer()                        // response header v1 TAG_BUFFER
	rb.PutInt32(0)                        // throttle_time_ms
	rb.PutInt16(0)                        // error_code (0 = no error at top level)
	rb.PutInt32(0)                        // session_id
	rb.PutCompactArrayLen(len(topicIDs)) // responses array

	for _, topicID := range topicIDs {
		rb.PutBytes(topicID[:])  // topic_id (16 bytes)
		rb.PutCompactArrayLen(1) // 1 partition entry

		// partition entry
		rb.PutInt32(0)                           // partition_index
		rb.PutInt16(protocol.ErrUnknownTopicID)  // error_code: 100
		rb.PutInt64(-1)                          // high_watermark
		rb.PutInt64(-1)                          // last_stable_offset
		rb.PutInt64(-1)                          // log_start_offset
		rb.PutByte(0x00)                         // aborted_transactions (null compact array)
		rb.PutInt32(-1)                          // preferred_read_replica
		rb.PutByte(0x00)                         // records (null compact bytes)
		rb.TagBuffer()                           // TAG_BUFFER for partition

		rb.TagBuffer() // TAG_BUFFER for topic
	}

	rb.TagBuffer() // TAG_BUFFER for response

	return rb.Build()
}
