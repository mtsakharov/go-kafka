package handler

import (
	"fmt"
	"sort"

	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// NewDescribeTopicsHandler returns a HandlerFunc for DescribeTopicPartitions (API key 75).
func NewDescribeTopicsHandler(meta *metadata.ClusterMetadata) HandlerFunc {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		clientID, bodyOffset := protocol.ParseFlexibleHeader(payload)
		fmt.Printf("Client ID: %s\n", clientID)

		offset := bodyOffset

		topicCount, offset := protocol.ParseCompactArrayLen(payload, offset)
		fmt.Printf("Topic count: %d\n", topicCount)

		topicNames := make([]string, 0, topicCount)
		for i := 0; i < topicCount; i++ {
			name, newOff := protocol.ParseCompactString(payload, offset)
			offset = newOff
			offset++ // TAG_BUFFER after each topic entry
			topicNames = append(topicNames, name)
			fmt.Printf("Topic name[%d]: '%s'\n", i, name)
		}

		sort.Strings(topicNames)

		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()
		rb.PutInt32(0) // throttle_time_ms
		rb.PutCompactArrayLen(len(topicNames))

		for _, topicName := range topicNames {
			topic, found := meta.Topics[topicName]
			if found {
				writeKnownTopic(rb, topic)
			} else {
				writeUnknownTopic(rb, topicName)
			}
		}

		rb.PutByte(0xff) // next_cursor (null)
		rb.TagBuffer()

		return rb.Build()
	}
}

func writeKnownTopic(rb *protocol.ResponseBuilder, topic *metadata.TopicMetadata) {
	rb.PutInt16(protocol.ErrNone)
	rb.PutCompactString(topic.Name)
	rb.PutBytes(topic.TopicID[:])
	rb.PutByte(0x00) // is_internal: false

	rb.PutCompactArrayLen(len(topic.Partitions))
	for _, p := range topic.Partitions {
		rb.PutInt16(protocol.ErrNone)
		rb.PutInt32(p.PartitionIndex)
		rb.PutInt32(p.LeaderID)
		rb.PutInt32(p.LeaderEpoch)

		rb.PutCompactArrayLen(len(p.Replicas))
		for _, r := range p.Replicas {
			rb.PutInt32(r)
		}

		rb.PutCompactArrayLen(len(p.ISR))
		for _, r := range p.ISR {
			rb.PutInt32(r)
		}

		rb.PutCompactArrayLen(0) // eligible_leader_replicas
		rb.PutCompactArrayLen(0) // last_known_elr
		rb.PutCompactArrayLen(0) // offline_replicas
		rb.TagBuffer()
	}

	rb.PutInt32(0) // topic_authorized_operations
	rb.TagBuffer()
}

func writeUnknownTopic(rb *protocol.ResponseBuilder, topicName string) {
	rb.PutInt16(protocol.ErrUnknownTopicOrPartition)
	rb.PutCompactString(topicName)
	rb.PutBytes(make([]byte, 16)) // topic_id (all zeros)
	rb.PutByte(0x00)              // is_internal: false
	rb.PutCompactArrayLen(0)      // partitions (empty)
	rb.PutInt32(0)                // topic_authorized_operations
	rb.TagBuffer()
}
