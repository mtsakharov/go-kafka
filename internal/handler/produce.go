package handler

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// NewProduceHandler returns a HandlerFunc for Produce (API key 0).
func NewProduceHandler(meta *metadata.ClusterMetadata) HandlerFunc {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		_, bodyOffset := protocol.ParseFlexibleHeader(payload)
		offset := bodyOffset

		_, offset = protocol.ParseCompactString(payload, offset) // transactional_id
		offset += 2                                              // acks (INT16)
		offset += 4                                              // timeout_ms (INT32)

		topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
		fmt.Printf("[produce] topic count: %d\n", topicCount)

		type partitionEntry struct {
			index   int32
			records []byte
		}
		type topicEntry struct {
			name       string
			partitions []partitionEntry
		}
		topics := make([]topicEntry, 0, topicCount)

		for i := 0; i < topicCount; i++ {
			name, newOff := protocol.ParseCompactString(payload, offset)
			offset = newOff
			fmt.Printf("[produce] topic: %s\n", name)

			partCount, newOff2 := protocol.ParseCompactArrayLen(payload, offset)
			offset = newOff2

			parts := make([]partitionEntry, 0, partCount)
			for j := 0; j < partCount; j++ {
				idx := int32(binary.BigEndian.Uint32(payload[offset : offset+4]))
				offset += 4
				offset += 4 // leader_epoch (INT32)

				// records: COMPACT_RECORDS — uvarint(len+1) then raw bytes
				recLen, newOff3 := readUvarint(payload, offset)
				offset = newOff3
				var records []byte
				if recLen > 0 {
					if actualLen := int(recLen) - 1; actualLen > 0 {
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

		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()                     // response header v1
		rb.PutCompactArrayLen(len(topics)) // responses — before throttle_time_ms

		for _, t := range topics {
			rb.PutCompactString(t.name)
			rb.PutCompactArrayLen(len(t.partitions))

			topicMeta, topicKnown := meta.Topics[t.name]

			for _, p := range t.partitions {
				rb.PutInt32(p.index)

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
					if err := writePartitionLog(meta.LogDir, t.name, p.index, p.records); err != nil {
						fmt.Printf("[produce] write error: %v\n", err)
					}
					rb.PutInt64(0)  // base_offset
					rb.PutInt64(-1) // log_append_time_ms
					rb.PutInt64(0)  // log_start_offset
				} else {
					rb.PutInt64(-1)
					rb.PutInt64(-1)
					rb.PutInt64(-1)
				}
				rb.PutCompactArrayLen(0) // record_errors (empty)
				rb.PutByte(0x00)         // error_message (null)
				rb.TagBuffer()
			}
			rb.TagBuffer()
		}

		rb.PutInt32(0) // throttle_time_ms — after responses
		rb.TagBuffer()

		return rb.Build()
	}
}

// writePartitionLog appends raw RecordBatch bytes to the partition log file,
// creating the directory and file if needed.
func writePartitionLog(logDir, topicName string, partitionIndex int32, records []byte) error {
	dir := filepath.Join(logDir, fmt.Sprintf("%s-%d", topicName, partitionIndex))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	path := filepath.Join(dir, "00000000000000000000.log")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	if _, err := f.Write(records); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	fmt.Printf("[produce] wrote %d bytes to %s\n", len(records), path)
	return nil
}

// readUvarint reads an unsigned varint (Protocol Buffers encoding).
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
