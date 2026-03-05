package produce

import (
	"encoding/binary"
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

func NewHandler(meta *metadata.ClusterMetadata) func(protocol.RequestHeader, []byte) []byte {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		_, bodyOffset := protocol.ParseFlexibleHeader(payload)
		offset := bodyOffset

		// transactional_id: COMPACT_NULLABLE_STRING (skip)
		_, offset = protocol.ParseCompactString(payload, offset)

		// acks: INT16 (skip)
		offset += 2

		// timeout_ms: INT32 (skip)
		offset += 4

		// topic_data: COMPACT_ARRAY
		topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
		fmt.Printf("[produce] topic count: %d\n", topicCount)

		type partitionEntry struct {
			index int32
		}
		type topicEntry struct {
			name       string
			partitions []partitionEntry
		}
		topics := make([]topicEntry, 0, topicCount)

		for i := 0; i < topicCount; i++ {
			// name: COMPACT_STRING
			name, newOff := protocol.ParseCompactString(payload, offset)
			offset = newOff
			fmt.Printf("[produce] topic: %s\n", name)

			// partition_data: COMPACT_ARRAY
			partCount, newOff2 := protocol.ParseCompactArrayLen(payload, offset)
			offset = newOff2

			parts := make([]partitionEntry, 0, partCount)
			for j := 0; j < partCount; j++ {
				// index: INT32
				idx := int32(binary.BigEndian.Uint32(payload[offset : offset+4]))
				offset += 4
				parts = append(parts, partitionEntry{index: idx})

				// skip rest of partition_data entry:
				// leader_epoch(4) + magic(1) + records(COMPACT_BYTES) + TAG_BUFFER(1)
				// records = uvarint(len+1) + bytes — skip by reading the length
				offset += 5 // leader_epoch(4) + magic(1)
				recLen, newOff3 := readUvarint(payload, offset)
				offset = newOff3
				if recLen > 1 {
					offset += int(recLen) - 1
				}
				offset++ // TAG_BUFFER for partition
			}

			offset++ // TAG_BUFFER for topic

			topics = append(topics, topicEntry{name: name, partitions: parts})
		}

		// Build response
		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()                     // response header v1 TAG_BUFFER
		rb.PutCompactArrayLen(len(topics)) // responses array — MUST come before throttle_time_ms

		for _, t := range topics {
			rb.PutCompactString(t.name)              // name
			rb.PutCompactArrayLen(len(t.partitions)) // partition_responses

			topicMeta, topicKnown := meta.Topics[t.name]

			for _, p := range t.partitions {
				rb.PutInt32(p.index) // index

				// Validate topic then partition.
				var errCode int16
				if !topicKnown {
					errCode = protocol.ErrUnknownTopicOrPartition
				} else {
					partitionKnown := false
					for _, pm := range topicMeta.Partitions {
						if pm.PartitionIndex == p.index {
							partitionKnown = true
							break
						}
					}
					if !partitionKnown {
						errCode = protocol.ErrUnknownTopicOrPartition
					}
				}

				rb.PutInt16(errCode)
				if errCode == protocol.ErrNone {
					rb.PutInt64(0)  // base_offset
					rb.PutInt64(-1) // log_append_time_ms
					rb.PutInt64(0)  // log_start_offset
				} else {
					rb.PutInt64(-1) // base_offset
					rb.PutInt64(-1) // log_append_time_ms
					rb.PutInt64(-1) // log_start_offset
				}
				rb.PutCompactArrayLen(0) // record_errors (empty)
				rb.PutByte(0x00)         // error_message (null)
				rb.TagBuffer()           // TAG_BUFFER for partition
			}
			rb.TagBuffer() // TAG_BUFFER for topic
		}

		rb.PutInt32(0)  // throttle_time_ms — MUST come after responses
		rb.TagBuffer()  // TAG_BUFFER for response

		return rb.Build()
	}
}

// readUvarint reads an unsigned varint (protobuf style) from buf at offset.
func readUvarint(buf []byte, offset int) (uint64, int) {
	var result uint64
	var shift uint
	for {
		b := buf[offset]
		offset++
		result |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
	}
	return result, offset
}
