// Package protocol implements the Kafka binary wire protocol.
//
// It provides:
//   - API key and error code constants
//   - RequestHeader parsing (fixed 8-byte header + flexible client_id header)
//   - Compact encoding helpers: ParseCompactString, ParseNullableString, ParseCompactArrayLen
//   - ResponseBuilder for constructing framed binary responses
package protocol

import "encoding/binary"

// ---------------------------------------------------------------------------
// API keys
// ---------------------------------------------------------------------------

const (
	APIKeyProduce                 int16 = 0
	APIKeyFetch                   int16 = 1
	APIKeyCreateTopics            int16 = 19
	APIKeyApiVersions             int16 = 18
	APIKeyDescribeTopicPartitions int16 = 75
)

// ---------------------------------------------------------------------------
// Supported version ranges
// ---------------------------------------------------------------------------

const (
	ProduceMinVersion                 int16 = 0
	ProduceMaxVersion                 int16 = 11
	FetchMinVersion                   int16 = 0
	FetchMaxVersion                   int16 = 16
	CreateTopicsMinVersion            int16 = 7
	CreateTopicsMaxVersion            int16 = 7
	ApiVersionsMinVersion             int16 = 0
	ApiVersionsMaxVersion             int16 = 4
	DescribeTopicPartitionsMinVersion int16 = 0
	DescribeTopicPartitionsMaxVersion int16 = 0
)

// ---------------------------------------------------------------------------
// Error codes
// ---------------------------------------------------------------------------

const (
	ErrNone                    int16 = 0
	ErrUnknownTopicOrPartition int16 = 3
	ErrUnsupportedVersion      int16 = 35
	ErrTopicAlreadyExists      int16 = 36
	ErrUnknownTopicID          int16 = 100
)

// ---------------------------------------------------------------------------
// Request header
// ---------------------------------------------------------------------------

// RequestHeader holds the fixed portion of every Kafka request
// (api_key + api_version + correlation_id).
type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
}

// ParseRequestHeader parses the first 8 bytes of a Kafka request payload.
func ParseRequestHeader(buf []byte) RequestHeader {
	return RequestHeader{
		APIKey:        int16(binary.BigEndian.Uint16(buf[0:2])),
		APIVersion:    int16(binary.BigEndian.Uint16(buf[2:4])),
		CorrelationID: int32(binary.BigEndian.Uint32(buf[4:8])),
	}
}

// ParseFlexibleHeader parses the client_id (NULLABLE_STRING) and TAG_BUFFER
// that follow the fixed header at offset 8 in flexible (v2+) request headers.
// Returns the client ID and the offset where the request body begins.
func ParseFlexibleHeader(buf []byte) (clientID string, bodyOffset int) {
	offset := 8
	clientID, offset = ParseNullableString(buf, offset)
	offset++ // TAG_BUFFER
	return clientID, offset
}

// ---------------------------------------------------------------------------
// Request parsing helpers
// ---------------------------------------------------------------------------

// ParseCompactString reads a COMPACT_STRING (uvarint length+1, then bytes).
func ParseCompactString(buf []byte, offset int) (string, int) {
	length := int(buf[offset]) - 1
	offset++
	if length < 0 {
		return "", offset
	}
	return string(buf[offset : offset+length]), offset + length
}

// ParseNullableString reads a NULLABLE_STRING (INT16 length prefix).
// A length of -1 indicates null.
func ParseNullableString(buf []byte, offset int) (string, int) {
	length := int(int16(binary.BigEndian.Uint16(buf[offset : offset+2])))
	offset += 2
	if length < 0 {
		return "", offset
	}
	return string(buf[offset : offset+length]), offset + length
}

// ParseCompactArrayLen reads the element count of a COMPACT_ARRAY (wire byte − 1).
func ParseCompactArrayLen(buf []byte, offset int) (int, int) {
	return int(buf[offset]) - 1, offset + 1
}

// ---------------------------------------------------------------------------
// Response builder
// ---------------------------------------------------------------------------

// ResponseBuilder accumulates bytes for a Kafka response message.
// The first 4 bytes are a size placeholder filled in by Build().
type ResponseBuilder struct {
	buf []byte
}

// NewResponseBuilder starts a response with a 4-byte size placeholder
// followed by the correlation ID.
func NewResponseBuilder(correlationID int32) *ResponseBuilder {
	rb := &ResponseBuilder{buf: make([]byte, 0, 128)}
	rb.buf = append(rb.buf, 0, 0, 0, 0) // size placeholder
	rb.PutInt32(correlationID)
	return rb
}

func (rb *ResponseBuilder) PutInt16(v int16) {
	b := [2]byte{}
	binary.BigEndian.PutUint16(b[:], uint16(v))
	rb.buf = append(rb.buf, b[:]...)
}

func (rb *ResponseBuilder) PutInt32(v int32) {
	b := [4]byte{}
	binary.BigEndian.PutUint32(b[:], uint32(v))
	rb.buf = append(rb.buf, b[:]...)
}

func (rb *ResponseBuilder) PutInt64(v int64) {
	b := [8]byte{}
	binary.BigEndian.PutUint64(b[:], uint64(v))
	rb.buf = append(rb.buf, b[:]...)
}

func (rb *ResponseBuilder) PutByte(v byte) {
	rb.buf = append(rb.buf, v)
}

func (rb *ResponseBuilder) PutBytes(v []byte) {
	rb.buf = append(rb.buf, v...)
}

// PutCompactString writes a COMPACT_STRING (length+1, then bytes).
func (rb *ResponseBuilder) PutCompactString(s string) {
	rb.buf = append(rb.buf, byte(len(s)+1))
	rb.buf = append(rb.buf, s...)
}

// PutCompactArrayLen writes a COMPACT_ARRAY length prefix (count+1).
func (rb *ResponseBuilder) PutCompactArrayLen(n int) {
	rb.buf = append(rb.buf, byte(n+1))
}

// PutUvarint writes an unsigned varint (Protocol Buffers encoding).
func (rb *ResponseBuilder) PutUvarint(v uint64) {
	for v >= 0x80 {
		rb.buf = append(rb.buf, byte(v)|0x80)
		v >>= 7
	}
	rb.buf = append(rb.buf, byte(v))
}

// PutCompactBytes writes COMPACT_NULLABLE_BYTES:
// nil → 0x00 (null), otherwise uvarint(len+1) then the bytes.
func (rb *ResponseBuilder) PutCompactBytes(data []byte) {
	if data == nil {
		rb.buf = append(rb.buf, 0x00)
		return
	}
	rb.PutUvarint(uint64(len(data) + 1))
	rb.buf = append(rb.buf, data...)
}

// TagBuffer appends a TAG_BUFFER (0x00) used in flexible message encoding.
func (rb *ResponseBuilder) TagBuffer() {
	rb.buf = append(rb.buf, 0x00)
}

// Build writes the message size into the first 4 bytes and returns the
// complete byte slice ready to send on the wire.
func (rb *ResponseBuilder) Build() []byte {
	binary.BigEndian.PutUint32(rb.buf[0:4], uint32(len(rb.buf)-4))
	return rb.buf
}
