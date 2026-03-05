package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"time"
)

const (
	apiProduce                 int16 = 0
	apiFetch                   int16 = 1
	apiCreateTopics            int16 = 19
	apiVersions                int16 = 18
	apiDescribeTopicPartitions int16 = 75
)

func main() {
	topic := flag.String("topic", "test", "topic name")
	partition := flag.Int("partition", 0, "partition index")
	key := flag.String("key", "mykey", "record key")
	value := flag.String("value", "hello", "record value")
	addr := flag.String("addr", "localhost:9092", "broker address")
	flag.Parse()

	conn, err := net.DialTimeout("tcp", *addr, 3*time.Second)
	must(err, "connect")
	defer conn.Close()

	fmt.Printf("Connected to %s\n\n", *addr)

	var corrID int32

	fmt.Println("--- ApiVersions ---")
	corrID++
	parseApiVersions(sendRequest(conn, apiVersions, 4, corrID, nil))

	fmt.Println("\n--- CreateTopics ---")
	corrID++
	doCreateTopics(conn, corrID, *topic, int32(*partition)+1)

	fmt.Println("\n--- DescribeTopicPartitions ---")
	corrID++
	topicID := describeTopicPartitions(conn, corrID, *topic)
	fmt.Printf("  Topic %q found, UUID: %x\n", *topic, topicID)

	fmt.Println("\n--- Produce ---")
	corrID++
	doProduce(conn, corrID, *topic, int32(*partition), *key, *value)

	fmt.Println("\n--- Fetch ---")
	corrID++
	doFetch(conn, corrID, topicID, int32(*partition))
}

func parseApiVersions(resp []byte) {
	off := 4
	errCode := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	if errCode != 0 {
		die("ApiVersions error_code=%d", errCode)
	}

	n := int(readUvarint(resp, &off) - 1)
	for i := 0; i < n; i++ {
		key := int16(binary.BigEndian.Uint16(resp[off : off+2]))
		minV := int16(binary.BigEndian.Uint16(resp[off+2 : off+4]))
		maxV := int16(binary.BigEndian.Uint16(resp[off+4 : off+6]))
		off += 6
		skipTagBuffer(resp, &off)
		fmt.Printf("  %-14s (key %2d): v%d - v%d\n", apiName(key), key, minV, maxV)
	}
}

func describeTopicPartitions(conn net.Conn, corrID int32, topic string) [16]byte {
	var body []byte
	body = putCompactArrayLen(body, 1)
	body = putCompactString(body, topic)
	body = putTagBuffer(body)
	body = putInt32(body, 100)
	body = append(body, 0xff)
	body = putTagBuffer(body)

	resp := sendRequest(conn, apiDescribeTopicPartitions, 0, corrID, body)

	off := 4
	skipTagBuffer(resp, &off)
	off += 4

	topicCount := int(readUvarint(resp, &off) - 1)
	if topicCount == 0 {
		die("empty DescribeTopicPartitions response")
	}

	errCode := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	name := readCompactString(resp, &off)
	var topicID [16]byte
	copy(topicID[:], resp[off:off+16])
	if errCode != 0 {
		die("DescribeTopicPartitions returned %s for %q", errCodeName(errCode), name)
	}
	if name != topic {
		die("DescribeTopicPartitions returned unexpected topic %q", name)
	}
	return topicID
}

func doCreateTopics(conn net.Conn, corrID int32, topic string, partitions int32) {
	var body []byte
	body = putCompactArrayLen(body, 1)
	body = putCompactString(body, topic)
	body = putInt32(body, partitions)
	body = putInt16(body, 1)
	body = putCompactArrayLen(body, 0) // assignments
	body = putCompactArrayLen(body, 0) // configs
	body = putTagBuffer(body)
	body = putInt32(body, 30_000)
	body = append(body, 0x00) // validate_only
	body = putTagBuffer(body)

	resp := sendRequest(conn, apiCreateTopics, 7, corrID, body)

	off := 4
	skipTagBuffer(resp, &off)
	off += 4 // throttle_time_ms

	if int(readUvarint(resp, &off)-1) == 0 {
		die("empty CreateTopics response")
	}

	name := readCompactString(resp, &off)
	off += 16 // topic_id
	errCode := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	errMsg := readCompactNullableString(resp, &off)

	if errCode != 0 && errCode != 36 {
		die("CreateTopics failed for %q: %s (%s)", name, errCodeName(errCode), errMsg)
	}

	switch errCode {
	case 0:
		fmt.Printf("  Created topic %q with %d partition(s)\n", name, partitions)
	case 36:
		fmt.Printf("  Topic %q already exists\n", name)
	}
}

func doProduce(conn net.Conn, corrID int32, topic string, partition int32, key, value string) {
	batch := buildRecordBatch([]byte(key), []byte(value))

	var body []byte
	body = append(body, 0x00)
	body = putInt16(body, -1)
	body = putInt32(body, 30_000)
	body = putCompactArrayLen(body, 1)
	body = putCompactString(body, topic)
	body = putCompactArrayLen(body, 1)
	body = putInt32(body, partition)
	body = putUvarint(body, uint64(len(batch)+1))
	body = append(body, batch...)
	body = putTagBuffer(body)
	body = putTagBuffer(body)
	body = putTagBuffer(body)

	resp := sendRequest(conn, apiProduce, 11, corrID, body)

	off := 4
	skipTagBuffer(resp, &off)

	if int(readUvarint(resp, &off)-1) == 0 {
		die("empty Produce response")
	}

	respTopic := readCompactString(resp, &off)
	if int(readUvarint(resp, &off)-1) == 0 {
		die("empty Produce partition response")
	}

	p := int32(binary.BigEndian.Uint32(resp[off : off+4]))
	off += 4
	errCode := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	baseOffset := int64(binary.BigEndian.Uint64(resp[off : off+8]))

	fmt.Printf("  Sent record: key=%q value=%q\n", key, value)
	fmt.Printf("  Response: topic=%s partition=%d offset=%d error=%s\n", respTopic, p, baseOffset, errCodeName(errCode))
}

func doFetch(conn net.Conn, corrID int32, topicID [16]byte, partition int32) {
	var body []byte
	body = putInt32(body, 1000)
	body = putInt32(body, 1)
	body = putInt32(body, 1<<20)
	body = append(body, 0x00)
	body = putInt32(body, 0)
	body = putInt32(body, -1)
	body = putCompactArrayLen(body, 1)
	body = append(body, topicID[:]...)
	body = putCompactArrayLen(body, 1)
	body = putInt32(body, partition)
	body = putInt32(body, -1)
	body = putInt64(body, 0)
	body = putInt32(body, -1)
	body = putInt64(body, 0)
	body = putInt32(body, 1<<20)
	body = putTagBuffer(body)
	body = putTagBuffer(body)
	body = putCompactArrayLen(body, 0)
	body = putCompactString(body, "")
	body = putTagBuffer(body)

	resp := sendRequest(conn, apiFetch, 16, corrID, body)

	off := 4
	skipTagBuffer(resp, &off)
	off += 4

	sessionErr := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	if sessionErr != 0 {
		die("Fetch session error: %s", errCodeName(sessionErr))
	}
	off += 4

	if int(readUvarint(resp, &off)-1) == 0 {
		die("empty Fetch response")
	}
	off += 16
	if int(readUvarint(resp, &off)-1) == 0 {
		die("Fetch returned no partitions")
	}
	part := int32(binary.BigEndian.Uint32(resp[off : off+4]))
	off += 4
	errCode := int16(binary.BigEndian.Uint16(resp[off : off+2]))
	off += 2
	if errCode != 0 {
		die("Fetch partition %d error: %s", part, errCodeName(errCode))
	}
	off += 8 + 8 + 8
	_ = readUvarint(resp, &off)
	off += 4
	recLen := int(readUvarint(resp, &off)) - 1
	if recLen <= 0 {
		fmt.Printf("  Fetched from partition %d:\n  No records\n", part)
		return
	}
	k, v := parseRecordBatch(resp[off : off+recLen])
	fmt.Printf("  Fetched from partition %d:\n", part)
	fmt.Printf("  Record: key=%q value=%q\n", k, v)
}

func parseRecordBatch(batch []byte) (string, string) {
	if len(batch) < 61 {
		die("RecordBatch too short: %d bytes", len(batch))
	}
	if int(binary.BigEndian.Uint32(batch[57:61])) == 0 {
		die("RecordBatch has no records")
	}
	off := 61
	recordCount := int(binary.BigEndian.Uint32(batch[57:61]))
	lastKey := ""
	lastVal := ""

	for i := 0; i < recordCount; i++ {
		_ = readVarint(batch, &off) // record length
		off++                       // attributes
		_ = readVarint(batch, &off) // timestamp_delta
		_ = readVarint(batch, &off) // offset_delta

		keyLen := int(readVarint(batch, &off))
		key := ""
		if keyLen >= 0 {
			key = string(batch[off : off+keyLen])
			off += keyLen
		}

		valLen := int(readVarint(batch, &off))
		val := ""
		if valLen >= 0 {
			val = string(batch[off : off+valLen])
			off += valLen
		}

		headerCount := int(readVarint(batch, &off))
		for h := 0; h < headerCount; h++ {
			off += int(readVarint(batch, &off))
			off += int(readVarint(batch, &off))
		}
		lastKey = key
		lastVal = val
	}
	return lastKey, lastVal
}

func buildRecordBatch(key, value []byte) []byte {
	var rec []byte
	rec = append(rec, 0x00)
	rec = putVarint(rec, 0)
	rec = putVarint(rec, 0)
	rec = putVarint(rec, int64(len(key)))
	rec = append(rec, key...)
	rec = putVarint(rec, int64(len(value)))
	rec = append(rec, value...)
	rec = putVarint(rec, 0)

	var records []byte
	records = putVarint(records, int64(len(rec)))
	records = append(records, rec...)

	now := time.Now().UnixMilli()
	var afterCRC []byte
	afterCRC = putInt16(afterCRC, 0)
	afterCRC = putInt32(afterCRC, 0)
	afterCRC = putInt64(afterCRC, now)
	afterCRC = putInt64(afterCRC, now)
	afterCRC = putInt64(afterCRC, -1)
	afterCRC = putInt16(afterCRC, -1)
	afterCRC = putInt32(afterCRC, -1)
	afterCRC = putInt32(afterCRC, 1)
	afterCRC = append(afterCRC, records...)

	table := crc32.MakeTable(crc32.Castagnoli)
	crc := crc32.Checksum(afterCRC, table)
	batchLen := int32(4 + 1 + 4 + len(afterCRC))

	var batch []byte
	batch = putInt64(batch, 0)
	batch = putInt32(batch, batchLen)
	batch = putInt32(batch, 0)
	batch = append(batch, 2)
	batch = putUint32(batch, crc)
	batch = append(batch, afterCRC...)
	return batch
}

func sendRequest(conn net.Conn, apiKey, version int16, corrID int32, body []byte) []byte {
	var payload []byte
	payload = putInt16(payload, apiKey)
	payload = putInt16(payload, version)
	payload = putInt32(payload, corrID)
	clientID := "demo-client"
	payload = putInt16(payload, int16(len(clientID)))
	payload = append(payload, clientID...)
	payload = putTagBuffer(payload)
	payload = append(payload, body...)

	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)

	_, err := conn.Write(frame)
	must(err, "write request")

	sizeBuf := make([]byte, 4)
	_, err = io.ReadFull(conn, sizeBuf)
	must(err, "read response size")

	n := binary.BigEndian.Uint32(sizeBuf)
	resp := make([]byte, n)
	_, err = io.ReadFull(conn, resp)
	must(err, "read response body")
	return resp
}

func putInt16(buf []byte, v int16) []byte {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], uint16(v))
	return append(buf, b[:]...)
}

func putInt32(buf []byte, v int32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(v))
	return append(buf, b[:]...)
}

func putUint32(buf []byte, v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func putInt64(buf []byte, v int64) []byte {
	var b [8]byte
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
	zigzag := uint64(v<<1) ^ uint64(v>>63)
	return putUvarint(buf, zigzag)
}

func putCompactString(buf []byte, s string) []byte {
	buf = putUvarint(buf, uint64(len(s)+1))
	return append(buf, s...)
}

func putCompactArrayLen(buf []byte, n int) []byte {
	return putUvarint(buf, uint64(n+1))
}

func putTagBuffer(buf []byte) []byte {
	return append(buf, 0x00)
}

func readUvarint(buf []byte, off *int) uint64 {
	v, n := binary.Uvarint(buf[*off:])
	if n <= 0 {
		die("invalid uvarint at offset %d", *off)
	}
	*off += n
	return v
}

func readVarint(buf []byte, off *int) int64 {
	v := readUvarint(buf, off)
	return int64(v>>1) ^ -int64(v&1)
}

func readCompactString(buf []byte, off *int) string {
	n := int(readUvarint(buf, off) - 1)
	s := string(buf[*off : *off+n])
	*off += n
	return s
}

func readCompactNullableString(buf []byte, off *int) string {
	n := int(readUvarint(buf, off))
	if n == 0 {
		return ""
	}
	n--
	s := string(buf[*off : *off+n])
	*off += n
	return s
}

func skipTagBuffer(buf []byte, off *int) {
	_ = readUvarint(buf, off)
}

func apiName(key int16) string {
	switch key {
	case apiProduce:
		return "Produce"
	case apiFetch:
		return "Fetch"
	case apiCreateTopics:
		return "CreateTopics"
	case apiVersions:
		return "ApiVersions"
	case apiDescribeTopicPartitions:
		return "DescribeTopics"
	default:
		return fmt.Sprintf("API(%d)", key)
	}
}

func errCodeName(code int16) string {
	switch code {
	case 0:
		return "NONE"
	case 3:
		return "UNKNOWN_TOPIC_OR_PARTITION"
	case 35:
		return "UNSUPPORTED_VERSION"
	case 36:
		return "TOPIC_ALREADY_EXISTS"
	case 100:
		return "UNKNOWN_TOPIC_ID"
	default:
		return fmt.Sprintf("ERROR(%d)", code)
	}
}

func must(err error, action string) {
	if err != nil {
		die("%s: %v", action, err)
	}
}

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
