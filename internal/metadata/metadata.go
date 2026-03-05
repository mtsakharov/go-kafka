package metadata

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
)

// TopicMetadata holds topic-level information from the cluster metadata log.
type TopicMetadata struct {
	Name       string
	TopicID    [16]byte // UUID
	Partitions []PartitionMetadata
}

// PartitionMetadata holds partition-level information.
type PartitionMetadata struct {
	PartitionIndex int32
	LeaderID       int32
	LeaderEpoch    int32
	Replicas       []int32
	ISR            []int32
}

// ClusterMetadata is the parsed result of the cluster metadata log.
type ClusterMetadata struct {
	LogDir     string
	Topics     map[string]*TopicMetadata  // keyed by topic name
	TopicsByID map[[16]byte]*TopicMetadata // keyed by UUID
}

// Record types inside the metadata log value.
const (
	recordTypeTopicRecord     = 2
	recordTypePartitionRecord = 3
)

// Record batch header size: 8+4+4+1+4+2+4+8+8+8+2+4+4 = 61 bytes.
const recordBatchHeaderSize = 61

// Load reads the cluster metadata log and returns parsed topic/partition data.
func Load(logDir string) (*ClusterMetadata, error) {
	logPath := filepath.Join(logDir, "__cluster_metadata-0", "00000000000000000000.log")

	data, err := os.ReadFile(logPath)
	if err != nil {
		return nil, fmt.Errorf("read metadata log: %w", err)
	}

	cm := &ClusterMetadata{
		LogDir:     logDir,
		Topics:     make(map[string]*TopicMetadata),
		TopicsByID: make(map[[16]byte]*TopicMetadata),
	}
	topicsByID := cm.TopicsByID // alias — same map

	offset := 0
	for offset+recordBatchHeaderSize <= len(data) {
		// batchLength is at bytes 8..11 (right after baseOffset)
		batchLength := int(binary.BigEndian.Uint32(data[offset+8 : offset+12]))
		recordCount := int(binary.BigEndian.Uint32(data[offset+57 : offset+61]))

		// Records start right after the 61-byte header.
		recOffset := offset + recordBatchHeaderSize
		// The entire batch occupies: 8 (baseOffset) + 4 (batchLength field) + batchLength
		batchEnd := offset + 12 + batchLength

		for i := 0; i < recordCount && recOffset < batchEnd; i++ {
			// --- parse one Record ---
			recordLen, newOff := readVarint(data, recOffset)
			recordDataStart := newOff
			recordDataEnd := recordDataStart + int(recordLen)

			p := newOff

			p++ // attributes (INT8, skip)

			_, p = readVarint(data, p) // timestampDelta
			_, p = readVarint(data, p) // offsetDelta

			// key
			keyLen, p2 := readVarint(data, p)
			p = p2
			if keyLen > 0 {
				p += int(keyLen)
			}

			// value
			valueLen, p3 := readVarint(data, p)
			p = p3

			if valueLen > 0 {
				vStart := p
				frameVersion := data[vStart]
				_ = frameVersion
				recordType := data[vStart+1]
				recordVersion := data[vStart+2]
				vOffset := vStart + 3

				switch recordType {
				case recordTypeTopicRecord:
					topic := parseTopicRecord(data, vOffset)
					cm.Topics[topic.Name] = topic
					topicsByID[topic.TopicID] = topic
					fmt.Printf("[metadata] TopicRecord: name=%q id=%x\n", topic.Name, topic.TopicID)

				case recordTypePartitionRecord:
					part, topicID := parsePartitionRecord(data, vOffset, recordVersion)
					if t, ok := topicsByID[topicID]; ok {
						t.Partitions = append(t.Partitions, part)
						fmt.Printf("[metadata] PartitionRecord: topic=%q partition=%d leader=%d\n",
							t.Name, part.PartitionIndex, part.LeaderID)
					}
				}
			}

			// Advance to next record.
			recOffset = recordDataEnd
		}

		offset = batchEnd
	}

	return cm, nil
}

// --- TopicRecord parsing ---

func parseTopicRecord(buf []byte, offset int) *TopicMetadata {
	// topicName: COMPACT_STRING (unsigned varint length, actual = varint-1)
	name, off := readCompactString(buf, offset)

	// topicId: UUID (16 bytes)
	var topicID [16]byte
	copy(topicID[:], buf[off:off+16])

	return &TopicMetadata{
		Name:    name,
		TopicID: topicID,
	}
}

// --- PartitionRecord parsing ---

func parsePartitionRecord(buf []byte, offset int, version byte) (PartitionMetadata, [16]byte) {
	off := offset

	// partitionId: INT32
	partitionID := int32(binary.BigEndian.Uint32(buf[off : off+4]))
	off += 4

	// topicId: UUID (16 bytes)
	var topicID [16]byte
	copy(topicID[:], buf[off:off+16])
	off += 16

	// replicas: COMPACT_ARRAY of INT32
	replicas, off2 := readCompactInt32Array(buf, off)
	off = off2

	// isr: COMPACT_ARRAY of INT32
	isr, off3 := readCompactInt32Array(buf, off)
	off = off3

	// removingReplicas: COMPACT_ARRAY of INT32 (skip)
	_, off = readCompactInt32Array(buf, off)

	// addingReplicas: COMPACT_ARRAY of INT32 (skip)
	_, off = readCompactInt32Array(buf, off)

	// leader: INT32
	leader := int32(binary.BigEndian.Uint32(buf[off : off+4]))
	off += 4

	// leaderRecoveryState: INT8 (skip)
	off++

	// leaderEpoch: INT32
	leaderEpoch := int32(binary.BigEndian.Uint32(buf[off : off+4]))

	return PartitionMetadata{
		PartitionIndex: partitionID,
		LeaderID:       leader,
		LeaderEpoch:    leaderEpoch,
		Replicas:       replicas,
		ISR:            isr,
	}, topicID
}

// --- low-level helpers ---

// readVarint reads a zigzag-encoded signed varint.
func readVarint(buf []byte, offset int) (int64, int) {
	uv, off := readUvarint(buf, offset)
	return int64(uv>>1) ^ -int64(uv&1), off
}

// readUvarint reads an unsigned varint (protobuf style).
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

// readCompactString reads a COMPACT_STRING: unsigned varint (len+1), then bytes.
func readCompactString(buf []byte, offset int) (string, int) {
	uv, off := readUvarint(buf, offset)
	length := int(uv) - 1
	if length <= 0 {
		return "", off
	}
	return string(buf[off : off+length]), off + length
}

// readCompactInt32Array reads a COMPACT_ARRAY of INT32 values.
func readCompactInt32Array(buf []byte, offset int) ([]int32, int) {
	uv, off := readUvarint(buf, offset)
	count := int(uv) - 1
	if count <= 0 {
		return nil, off
	}
	arr := make([]int32, count)
	for i := 0; i < count; i++ {
		arr[i] = int32(binary.BigEndian.Uint32(buf[off : off+4]))
		off += 4
	}
	return arr, off
}
