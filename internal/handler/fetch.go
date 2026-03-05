package handler

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// NewFetchHandler returns a HandlerFunc for Fetch (API key 1).
func NewFetchHandler(meta *metadata.ClusterMetadata) HandlerFunc {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		_, bodyOffset := protocol.ParseFlexibleHeader(payload)
		offset := bodyOffset

		// Skip: max_wait_ms(4) + min_bytes(4) + max_bytes(4) + isolation_level(1)
		//       + session_id(4) + session_epoch(4) = 21 bytes
		offset += 21

		topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
		fmt.Printf("[fetch] topic count: %d\n", topicCount)

		type fetchTopic struct {
			topicID        [16]byte
			partitionIndex int32
		}
		topics := make([]fetchTopic, 0, topicCount)

		for i := 0; i < topicCount; i++ {
			var topicID [16]byte
			copy(topicID[:], payload[offset:offset+16])
			offset += 16
			fmt.Printf("[fetch] topic_id: %x\n", topicID)

			// Each partition entry: partition(4) + leader_epoch(4) + fetch_offset(8)
			//   + last_fetched_epoch(4) + log_start_offset(8) + max_bytes(4) + TAG_BUFFER(1) = 33 bytes
			partCount, newOff := protocol.ParseCompactArrayLen(payload, offset)
			offset = newOff

			var partitionIndex int32
			if partCount > 0 {
				partitionIndex = int32(binary.BigEndian.Uint32(payload[offset : offset+4]))
				offset += partCount * 33
			}

			offset++ // TAG_BUFFER for topic

			topics = append(topics, fetchTopic{topicID: topicID, partitionIndex: partitionIndex})
		}

		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()
		rb.PutInt32(0)                     // throttle_time_ms
		rb.PutInt16(0)                     // error_code (session-level)
		rb.PutInt32(0)                     // session_id
		rb.PutCompactArrayLen(len(topics)) // responses array

		for _, t := range topics {
			rb.PutBytes(t.topicID[:])
			rb.PutCompactArrayLen(1) // 1 partition entry

			topic, known := meta.TopicsByID[t.topicID]
			if !known {
				rb.PutInt32(t.partitionIndex)
				rb.PutInt16(protocol.ErrUnknownTopicID)
				rb.PutInt64(-1)         // high_watermark
				rb.PutInt64(-1)         // last_stable_offset
				rb.PutInt64(-1)         // log_start_offset
				rb.PutByte(0x00)        // aborted_transactions (null)
				rb.PutInt32(-1)         // preferred_read_replica
				rb.PutCompactBytes(nil) // records (null)
				rb.TagBuffer()
			} else {
				records := readPartitionLog(meta.LogDir, topic.Name, t.partitionIndex)
				rb.PutInt32(t.partitionIndex)
				rb.PutInt16(protocol.ErrNone)
				rb.PutInt64(1)              // high_watermark
				rb.PutInt64(0)              // last_stable_offset
				rb.PutInt64(0)              // log_start_offset
				rb.PutByte(0x00)            // aborted_transactions (null)
				rb.PutInt32(-1)             // preferred_read_replica
				rb.PutCompactBytes(records) // nil = empty topic
				rb.TagBuffer()
			}

			rb.TagBuffer() // TAG_BUFFER for topic
		}

		rb.TagBuffer() // TAG_BUFFER for response

		return rb.Build()
	}
}

// readPartitionLog returns the raw bytes of a partition log file, or nil if
// the file doesn't exist or is empty.
func readPartitionLog(logDir, topicName string, partitionIndex int32) []byte {
	path := filepath.Join(logDir,
		fmt.Sprintf("%s-%d", topicName, partitionIndex),
		"00000000000000000000.log")

	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		fmt.Printf("[fetch] no log or empty: %s\n", path)
		return nil
	}

	fmt.Printf("[fetch] read %d bytes from %s\n", len(data), path)
	return data
}
