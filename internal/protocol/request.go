package protocol

import "encoding/binary"

// ParseCompactString reads a COMPACT_STRING at the given offset.
// Returns the string value and the new offset past the string.
func ParseCompactString(buf []byte, offset int) (string, int) {
	length := int(buf[offset]) - 1
	offset++
	if length < 0 {
		return "", offset
	}
	s := string(buf[offset : offset+length])
	return s, offset + length
}

// ParseNullableString reads a NULLABLE_STRING (INT16 length prefix) at the
// given offset. A length of -1 indicates null. Returns the string value and
// the new offset.
func ParseNullableString(buf []byte, offset int) (string, int) {
	length := int(int16(binary.BigEndian.Uint16(buf[offset : offset+2])))
	offset += 2
	if length < 0 {
		return "", offset
	}
	s := string(buf[offset : offset+length])
	return s, offset + length
}

// ParseCompactArrayLen reads the length of a COMPACT_ARRAY at the given offset.
// Returns the actual element count (wire byte minus 1) and the new offset.
func ParseCompactArrayLen(buf []byte, offset int) (int, int) {
	n := int(buf[offset]) - 1
	return n, offset + 1
}
