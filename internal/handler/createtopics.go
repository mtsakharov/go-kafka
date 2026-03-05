package handler

import (
	"encoding/binary"
	"fmt"

	"github.com/mtsakharov/go-kafka/internal/metadata"
	"github.com/mtsakharov/go-kafka/internal/protocol"
)

type createTopicRequest struct {
	name          string
	numPartitions int32
}

// NewCreateTopicsHandler returns a HandlerFunc for CreateTopics (API key 19).
func NewCreateTopicsHandler(meta *metadata.ClusterMetadata) HandlerFunc {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		if header.APIVersion < protocol.CreateTopicsMinVersion || header.APIVersion > protocol.CreateTopicsMaxVersion {
			return unsupportedCreateTopicsResponse(header.CorrelationID)
		}

		_, offset := protocol.ParseFlexibleHeader(payload)

		topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
		topics := make([]createTopicRequest, 0, topicCount)

		for i := 0; i < topicCount; i++ {
			name, off2 := protocol.ParseCompactString(payload, offset)
			offset = off2

			numPartitions := int32(binary.BigEndian.Uint32(payload[offset : offset+4]))
			offset += 4
			offset += 2 // replication_factor

			assignCount, off3 := protocol.ParseCompactArrayLen(payload, offset)
			offset = off3
			for j := 0; j < assignCount; j++ {
				offset += 4 // partition_index
				replicaCount, off4 := protocol.ParseCompactArrayLen(payload, offset)
				offset = off4 + replicaCount*4
				offset++ // TAG_BUFFER
			}

			configCount, off5 := protocol.ParseCompactArrayLen(payload, offset)
			offset = off5
			for j := 0; j < configCount; j++ {
				_, off6 := protocol.ParseCompactString(payload, offset)
				offset = off6
				offset = skipCompactNullableString(payload, offset)
				offset++ // TAG_BUFFER
			}

			offset++ // TAG_BUFFER

			topics = append(topics, createTopicRequest{
				name:          name,
				numPartitions: numPartitions,
			})
		}

		offset += 4 // timeout_ms
		offset++    // validate_only
		offset++    // TAG_BUFFER

		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()
		rb.PutInt32(0) // throttle_time_ms
		rb.PutCompactArrayLen(len(topics))

		for _, t := range topics {
			rb.PutCompactString(t.name)

			var errCode int16
			var errMsg string
			topicID := [16]byte{}

			if t.numPartitions <= 0 {
				errCode = protocol.ErrUnknownTopicOrPartition
				errMsg = "num_partitions must be > 0"
			} else {
				createdTopic, created, err := meta.CreateTopic(t.name, t.numPartitions)
				if err != nil {
					errCode = protocol.ErrUnknownTopicOrPartition
					errMsg = err.Error()
				} else {
					topicID = createdTopic.TopicID
					if !created {
						errCode = protocol.ErrTopicAlreadyExists
						errMsg = "topic already exists"
					}
				}
			}

			rb.PutBytes(topicID[:])
			rb.PutInt16(errCode)
			if errMsg == "" {
				rb.PutByte(0x00) // null compact nullable string
			} else {
				rb.PutCompactString(errMsg)
			}
			rb.TagBuffer()
		}

		rb.TagBuffer()
		fmt.Printf("[create-topics] created/checked %d topic(s)\n", len(topics))
		return rb.Build()
	}
}

func unsupportedCreateTopicsResponse(correlationID int32) []byte {
	rb := protocol.NewResponseBuilder(correlationID)
	rb.TagBuffer()
	rb.PutInt32(0)
	rb.PutCompactArrayLen(1)
	rb.PutCompactString("")
	rb.PutBytes(make([]byte, 16))
	rb.PutInt16(protocol.ErrUnsupportedVersion)
	rb.PutCompactString("unsupported version")
	rb.TagBuffer()
	rb.TagBuffer()
	return rb.Build()
}

func skipCompactNullableString(buf []byte, offset int) int {
	length, n := binary.Uvarint(buf[offset:])
	if n <= 0 {
		return offset
	}
	offset += n
	if length == 0 {
		return offset
	}
	return offset + int(length-1)
}
