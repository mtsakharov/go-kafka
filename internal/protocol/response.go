package protocol

import "encoding/binary"

// ResponseBuilder accumulates bytes for a Kafka response message.
// The first 4 bytes are reserved for the message size, which is filled in by Build().
type ResponseBuilder struct {
	buf []byte
}

// NewResponseBuilder starts a response with a 4-byte size placeholder
// followed by the correlation ID (response header v0).
func NewResponseBuilder(correlationID int32) *ResponseBuilder {
	rb := &ResponseBuilder{buf: make([]byte, 0, 128)}
	rb.buf = append(rb.buf, 0, 0, 0, 0) // size placeholder
	rb.PutInt32(correlationID)
	return rb
}

// PutInt16 appends a big-endian int16.
func (rb *ResponseBuilder) PutInt16(v int16) {
	b := make([]byte, 2)
	binary.BigEndian.PutUint16(b, uint16(v))
	rb.buf = append(rb.buf, b...)
}

// PutInt32 appends a big-endian int32.
func (rb *ResponseBuilder) PutInt32(v int32) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	rb.buf = append(rb.buf, b...)
}

// PutInt64 appends a big-endian int64.
func (rb *ResponseBuilder) PutInt64(v int64) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	rb.buf = append(rb.buf, b...)
}

// PutByte appends a single byte.
func (rb *ResponseBuilder) PutByte(v byte) {
	rb.buf = append(rb.buf, v)
}

// PutBytes appends raw bytes.
func (rb *ResponseBuilder) PutBytes(v []byte) {
	rb.buf = append(rb.buf, v...)
}

// PutCompactString appends a COMPACT_STRING (length+1 prefix, then string bytes).
func (rb *ResponseBuilder) PutCompactString(s string) {
	rb.buf = append(rb.buf, byte(len(s)+1))
	rb.buf = append(rb.buf, []byte(s)...)
}

// PutCompactArrayLen writes a COMPACT_ARRAY length prefix (count + 1).
func (rb *ResponseBuilder) PutCompactArrayLen(n int) {
	rb.buf = append(rb.buf, byte(n+1))
}

// PutUvarint appends an unsigned varint (Protocol Buffers style).
func (rb *ResponseBuilder) PutUvarint(v uint64) {
	for v >= 0x80 {
		rb.buf = append(rb.buf, byte(v)|0x80)
		v >>= 7
	}
	rb.buf = append(rb.buf, byte(v))
}

// PutCompactBytes appends COMPACT_NULLABLE_BYTES:
// null → 0x00, non-null → uvarint(len+1) then the bytes.
func (rb *ResponseBuilder) PutCompactBytes(data []byte) {
	if data == nil {
		rb.buf = append(rb.buf, 0x00)
		return
	}
	rb.PutUvarint(uint64(len(data) + 1))
	rb.buf = append(rb.buf, data...)
}

// TagBuffer appends a TAG_BUFFER (0x00).
func (rb *ResponseBuilder) TagBuffer() {
	rb.buf = append(rb.buf, 0x00)
}

// Build finalises the response by writing the message size into the first
// 4 bytes and returns the complete byte slice ready to send on the wire.
func (rb *ResponseBuilder) Build() []byte {
	messageSize := uint32(len(rb.buf) - 4) // exclude the size field itself
	binary.BigEndian.PutUint32(rb.buf[0:4], messageSize)
	return rb.buf
}
