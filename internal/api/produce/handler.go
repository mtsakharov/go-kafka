package produce

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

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
			index   int32
			records []byte // raw RecordBatch bytes from the request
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

				// leader_epoch: INT32 (skip)
				offset += 4

				// records: COMPACT_RECORDS (uvarint = actualLen+1, then raw bytes)
				recLen, newOff3 := readUvarint(payload, offset)
				offset = newOff3
				var records []byte
				if recLen > 0 {
					actualLen := int(recLen) - 1
					if actualLen > 0 {
						records = make([]byte, actualLen)
						copy(records, payload[offset:offset+actualLen])
						offset += actualLen
					}
				}

				offset++ // TAG_BUFFER for partition

				parts = append(parts, partitionEntry{index: idx, records: records})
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
					// Write the RecordBatch to disk.
					if err := writePartitionLog(meta.LogDir, t.name, p.index, p.records); err != nil {
						fmt.Printf("[produce] failed to write log: %v\n", err)
					}
					rb.PutInt64(0)  // base_offset
					rb.PutInt64(-1) // log_append_time_ms (-1 = create time)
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

		rb.PutInt32(0) // throttle_time_ms — MUST come after responses
		rb.TagBuffer() // TAG_BUFFER for response

		return rb.Build()
	}
}

// writePartitionLog appends raw RecordBatch bytes to the partition log file,
// creating the directory and file if they don't already exist.
func writePartitionLog(logDir, topicName string, partitionIndex int32, records []byte) error {
	dir := filepath.Join(logDir, fmt.Sprintf("%s-%d", topicName, partitionIndex))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	path := filepath.Join(dir, "00000000000000000000.log")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open log %s: %w", path, err)
	}
	defer f.Close()
	if _, err := f.Write(records); err != nil {
		return fmt.Errorf("write log %s: %w", path, err)
	}
	fmt.Printf("[produce] wrote %d bytes to %s\n", len(records), path)
	return nil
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
