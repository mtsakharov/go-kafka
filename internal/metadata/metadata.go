// Package metadata loads and parses the Kafka cluster metadata log.
//
// The cluster metadata is stored in KRaft format at:
//
//	<log.dirs>/__cluster_metadata-0/00000000000000000000.log
//
// The log contains RecordBatch entries. Each record's value payload starts with
// a 3-byte envelope (frameVersion, type, version) followed by type-specific data:
//   - type 2 (TopicRecord):     topic name (COMPACT_STRING) + UUID (16 bytes)
//   - type 3 (PartitionRecord): partition id (INT32) + topic UUID + replicas + ISR + leader
//
// Load returns a [ClusterMetadata] with topics indexed by name and by UUID.
package metadata

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"time"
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
	mu         sync.RWMutex
	LogDir     string
	Topics     map[string]*TopicMetadata   // keyed by topic name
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

// GetTopic returns topic metadata by name.
func (cm *ClusterMetadata) GetTopic(name string) (*TopicMetadata, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	t, ok := cm.Topics[name]
	return t, ok
}

// GetTopicByID returns topic metadata by UUID.
func (cm *ClusterMetadata) GetTopicByID(id [16]byte) (*TopicMetadata, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	t, ok := cm.TopicsByID[id]
	return t, ok
}

// CreateTopic adds a new topic with N partitions and persists it to metadata log.
// Returns topic metadata, whether it was newly created, and error on persistence failure.
func (cm *ClusterMetadata) CreateTopic(name string, partitions int32) (*TopicMetadata, bool, error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if t, ok := cm.Topics[name]; ok {
		return t, false, nil
	}

	var topicID [16]byte
	if _, err := rand.Read(topicID[:]); err != nil {
		binary.BigEndian.PutUint64(topicID[0:8], uint64(time.Now().UnixNano()))
		binary.BigEndian.PutUint64(topicID[8:16], uint64(time.Now().UnixNano())^uint64(len(cm.Topics)+1))
	}

	ps := make([]PartitionMetadata, partitions)
	for i := int32(0); i < partitions; i++ {
		ps[i] = PartitionMetadata{
			PartitionIndex: i,
			LeaderID:       1,
			LeaderEpoch:    0,
			Replicas:       []int32{1},
			ISR:            []int32{1},
		}
	}

	t := &TopicMetadata{
		Name:       name,
		TopicID:    topicID,
		Partitions: ps,
	}

	if err := cm.appendTopicRecords(t); err != nil {
		return nil, false, err
	}
	cm.Topics[name] = t
	cm.TopicsByID[topicID] = t
	return t, true, nil
}

func (cm *ClusterMetadata) appendTopicRecords(topic *TopicMetadata) error {
	values := make([][]byte, 0, 1+len(topic.Partitions))
	values = append(values, buildTopicRecordValue(topic.Name, topic.TopicID))
	for _, p := range topic.Partitions {
		values = append(values, buildPartitionRecordValue(p, topic.TopicID))
	}

	batch := buildMetadataBatch(values)
	path := filepath.Join(cm.LogDir, "__cluster_metadata-0", "00000000000000000000.log")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("mkdir metadata dir: %w", err)
	}

	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open metadata log: %w", err)
	}
	defer f.Close()

	if _, err := f.Write(batch); err != nil {
		return fmt.Errorf("append metadata log: %w", err)
	}
	return nil
}

func buildTopicRecordValue(name string, topicID [16]byte) []byte {
	v := []byte{0x00, byte(recordTypeTopicRecord), 0x00}
	v = putCompactString(v, name)
	v = append(v, topicID[:]...)
	return v
}

func buildPartitionRecordValue(p PartitionMetadata, topicID [16]byte) []byte {
	v := []byte{0x00, byte(recordTypePartitionRecord), 0x00}
	v = putInt32(v, p.PartitionIndex)
	v = append(v, topicID[:]...)
	v = putCompactInt32Array(v, p.Replicas)
	v = putCompactInt32Array(v, p.ISR)
	v = putCompactInt32Array(v, nil) // removingReplicas
	v = putCompactInt32Array(v, nil) // addingReplicas
	v = putInt32(v, p.LeaderID)
	v = append(v, 0x00) // leaderRecoveryState
	v = putInt32(v, p.LeaderEpoch)
	return v
}

func buildMetadataBatch(values [][]byte) []byte {
	var records []byte
	for i, v := range values {
		records = append(records, buildMetadataRecord(v, int64(i))...)
	}

	now := time.Now().UnixMilli()
	var afterCRC []byte
	afterCRC = putInt16(afterCRC, 0)                    // attributes
	afterCRC = putInt32(afterCRC, int32(len(values)-1)) // lastOffsetDelta
	afterCRC = putInt64(afterCRC, now)                  // baseTimestamp
	afterCRC = putInt64(afterCRC, now)                  // maxTimestamp
	afterCRC = putInt64(afterCRC, -1)                   // producerId
	afterCRC = putInt16(afterCRC, -1)                   // producerEpoch
	afterCRC = putInt32(afterCRC, -1)                   // baseSequence
	afterCRC = putInt32(afterCRC, int32(len(values)))   // recordCount
	afterCRC = append(afterCRC, records...)

	crc := crc32.Checksum(afterCRC, crc32.MakeTable(crc32.Castagnoli))
	batchLength := int32(4 + 1 + 4 + len(afterCRC))

	var batch []byte
	batch = putInt64(batch, 0) // baseOffset
	batch = putInt32(batch, batchLength)
	batch = putInt32(batch, 0)    // partitionLeaderEpoch
	batch = append(batch, 2)      // magic
	batch = putUint32(batch, crc) // crc32c
	batch = append(batch, afterCRC...)
	return batch
}

func buildMetadataRecord(value []byte, offsetDelta int64) []byte {
	var record []byte
	record = append(record, 0x00)                 // attributes
	record = putVarint(record, 0)                 // timestampDelta
	record = putVarint(record, offsetDelta)       // offsetDelta
	record = putVarint(record, -1)                // keyLength (null)
	record = putVarint(record, int64(len(value))) // valueLength
	record = append(record, value...)
	record = putVarint(record, 0) // headersCount

	var out []byte
	out = putVarint(out, int64(len(record))) // record length
	out = append(out, record...)
	return out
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

func putInt16(buf []byte, v int16) []byte {
	b := [2]byte{}
	binary.BigEndian.PutUint16(b[:], uint16(v))
	return append(buf, b[:]...)
}

func putInt32(buf []byte, v int32) []byte {
	b := [4]byte{}
	binary.BigEndian.PutUint32(b[:], uint32(v))
	return append(buf, b[:]...)
}

func putUint32(buf []byte, v uint32) []byte {
	b := [4]byte{}
	binary.BigEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func putInt64(buf []byte, v int64) []byte {
	b := [8]byte{}
	binary.BigEndian.PutUint64(b[:], uint64(v))
	return append(buf, b[:]...)
}

func putUvarint(buf []byte, v uint64) []byte {
	for v >= 0x80 {
		buf = append(buf, byte(v)|0x80)
		v >>= 7
	}
	return append(buf, byte(v))
}

func putVarint(buf []byte, v int64) []byte {
	uv := uint64(v<<1) ^ uint64(v>>63)
	return putUvarint(buf, uv)
}

func putCompactString(buf []byte, s string) []byte {
	buf = putUvarint(buf, uint64(len(s)+1))
	return append(buf, s...)
}

func putCompactInt32Array(buf []byte, arr []int32) []byte {
	buf = putUvarint(buf, uint64(len(arr)+1))
	for _, v := range arr {
		buf = putInt32(buf, v)
	}
	return buf
}
