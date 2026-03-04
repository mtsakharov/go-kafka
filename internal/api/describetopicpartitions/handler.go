package describetopicpartitions

import (
	"fmt"
	"sort"

	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

// NewHandler returns a HandlerFunc that looks up topics in the given cluster metadata.
func NewHandler(meta *metadata.ClusterMetadata) func(protocol.RequestHeader, []byte) []byte {
	return func(header protocol.RequestHeader, payload []byte) []byte {
		clientID, bodyOffset := protocol.ParseFlexibleHeader(payload)
		fmt.Printf("Client ID: %s\n", clientID)

		offset := bodyOffset

		// topics compact array — read ALL topic names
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

		// Sort alphabetically as required by the spec
		sort.Strings(topicNames)

		// Build response
		rb := protocol.NewResponseBuilder(header.CorrelationID)
		rb.TagBuffer()                       // response header v1 TAG_BUFFER
		rb.PutInt32(0)                       // throttle_time_ms
		rb.PutCompactArrayLen(len(topicNames)) // topics array

		for _, topicName := range topicNames {
			topic, found := meta.Topics[topicName]
			if found {
				writeKnownTopic(rb, topic)
			} else {
				writeUnknownTopic(rb, topicName)
			}
		}

		// next_cursor (null = 0xff)
		rb.PutByte(0xff)
		// TAG_BUFFER for response
		rb.TagBuffer()

		response := rb.Build()
		fmt.Printf("Sending response: %d bytes\n", len(response))
		fmt.Printf("Response hex: % x\n", response)
		return response
	}
}

// writeKnownTopic writes a topic entry for a topic that exists in the metadata.
func writeKnownTopic(rb *protocol.ResponseBuilder, topic *metadata.TopicMetadata) {
	rb.PutInt16(protocol.ErrNone)       // error_code: 0
	rb.PutCompactString(topic.Name)     // topic_name
	rb.PutBytes(topic.TopicID[:])       // topic_id (16 bytes UUID)
	rb.PutByte(0x00)                    // is_internal: false

	// partitions compact array
	rb.PutCompactArrayLen(len(topic.Partitions))

	for _, p := range topic.Partitions {
		rb.PutInt16(protocol.ErrNone)   // error_code: 0
		rb.PutInt32(p.PartitionIndex)   // partition_index
		rb.PutInt32(p.LeaderID)         // leader_id
		rb.PutInt32(p.LeaderEpoch)      // leader_epoch

		// replica_nodes
		rb.PutCompactArrayLen(len(p.Replicas))
		for _, r := range p.Replicas {
			rb.PutInt32(r)
		}

		// isr_nodes
		rb.PutCompactArrayLen(len(p.ISR))
		for _, r := range p.ISR {
			rb.PutInt32(r)
		}

		rb.PutCompactArrayLen(0) // eligible_leader_replicas (empty)
		rb.PutCompactArrayLen(0) // last_known_elr (empty)
		rb.PutCompactArrayLen(0) // offline_replicas (empty)
		rb.TagBuffer()           // TAG_BUFFER for partition
	}

	rb.PutInt32(0)   // topic_authorized_operations
	rb.TagBuffer()   // TAG_BUFFER for topic
}

// writeUnknownTopic writes a topic entry for a topic that doesn't exist.
func writeUnknownTopic(rb *protocol.ResponseBuilder, topicName string) {
	rb.PutInt16(protocol.ErrUnknownTopicOrPartition) // error_code: 3
	rb.PutCompactString(topicName)                    // topic_name
	rb.PutBytes(make([]byte, 16))                     // topic_id (all zeros)
	rb.PutByte(0x00)                                  // is_internal: false
	rb.PutCompactArrayLen(0)                          // partitions (empty)
	rb.PutInt32(0)                                    // topic_authorized_operations
	rb.TagBuffer()                                    // TAG_BUFFER for topic
}
