package protocol

import "encoding/binary"

// RequestHeader holds the fixed portion of every Kafka request header
// (api_key + api_version + correlation_id).
type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
}

// ParseRequestHeader parses the first 8 bytes of a Kafka request.
func ParseRequestHeader(buf []byte) RequestHeader {
	return RequestHeader{
		APIKey:        int16(binary.BigEndian.Uint16(buf[0:2])),
		APIVersion:    int16(binary.BigEndian.Uint16(buf[2:4])),
		CorrelationID: int32(binary.BigEndian.Uint32(buf[4:8])),
	}
}

// CorrelationIDBytes returns the 4-byte big-endian representation of the
// correlation ID, ready for inclusion in a response.
func (h RequestHeader) CorrelationIDBytes() []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(h.CorrelationID))
	return b
}

// ParseFlexibleHeader parses the flexible header fields (client_id +
// TAG_BUFFER) that follow the fixed header at offset 8. In request header v2
// client_id is a NULLABLE_STRING (INT16 length prefix), not a compact string.
// Returns the client ID and the offset where the request body begins.
func ParseFlexibleHeader(buf []byte) (clientID string, bodyOffset int) {
	offset := 8
	clientID, offset = ParseNullableString(buf, offset)
	offset++ // TAG_BUFFER
	return clientID, offset
}
