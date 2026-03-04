package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

func main() {
	// You can use print statements as follows for debugging, they'll be visible when running tests.
	fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("error accepting connection: ", err.Error())
			os.Exit(1)
		}

		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	// Keep reading requests from the same connection
	for {
		// First, read the message size (4 bytes)
		sizeBuf := make([]byte, 4)
		_, err := io.ReadFull(conn, sizeBuf)
		if err != nil {
			if err == io.EOF {
				fmt.Println("Client closed connection")
				return
			}
			fmt.Println("error reading message size: ", err.Error())
			return
		}

		messageSize := binary.BigEndian.Uint32(sizeBuf)
		fmt.Printf("Reading message of size: %d\n", messageSize)

		// Read the rest of the message (header + body)
		messageBuf := make([]byte, messageSize)
		_, err = io.ReadFull(conn, messageBuf)
		if err != nil {
			fmt.Println("error reading message: ", err.Error())
			return
		}

		// Parse request header
		requestAPIKey := binary.BigEndian.Uint16(messageBuf[0:2])
		requestAPIVersion := binary.BigEndian.Uint16(messageBuf[2:4])
		correlationID := messageBuf[4:8]

		fmt.Printf("API Key: %d, API Version: %d, Correlation ID: %v\n",
			requestAPIKey, requestAPIVersion, correlationID)

		// Route to appropriate handler
		if requestAPIKey == 18 {
			handleApiVersions(conn, requestAPIVersion, correlationID)
		} else if requestAPIKey == 75 {
			handleDescribeTopicPartitions(conn, requestAPIVersion, correlationID, messageBuf)
		} else {
			// For other APIs, send basic response
			sendBasicResponse(conn, correlationID)
		}
	}
}

func handleApiVersions(conn net.Conn, version uint16, correlationID []byte) {
	var errorCode int16 = 0

	// Check if the version is supported (we support versions 0-4)
	if version < 0 || version > 4 {
		errorCode = 35 // UNSUPPORTED_VERSION
	}

	// Build response body
	body := make([]byte, 0)

	// error_code (2 bytes)
	errorCodeBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(errorCodeBytes, uint16(errorCode))
	body = append(body, errorCodeBytes...)

	// api_keys COMPACT_ARRAY (2 elements)
	body = append(body, 0x03)

	// First API entry: ApiVersions (API key 18)
	apiKeyBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(apiKeyBytes, 18)
	body = append(body, apiKeyBytes...)

	minVersionBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(minVersionBytes, 0)
	body = append(body, minVersionBytes...)

	maxVersionBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(maxVersionBytes, 4)
	body = append(body, maxVersionBytes...)

	body = append(body, 0x00) // TAG_BUFFER

	// Second API entry: DescribeTopicPartitions (API key 75)
	apiKeyBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(apiKeyBytes2, 75)
	body = append(body, apiKeyBytes2...)

	minVersionBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(minVersionBytes2, 0)
	body = append(body, minVersionBytes2...)

	maxVersionBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(maxVersionBytes2, 0)
	body = append(body, maxVersionBytes2...)

	body = append(body, 0x00) // TAG_BUFFER

	// throttle_time_ms (4 bytes)
	throttleTimeBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(throttleTimeBytes, 0)
	body = append(body, throttleTimeBytes...)

	body = append(body, 0x00) // TAG_BUFFER

	// Build complete response with header
	response := make([]byte, 0)

	// message_size (4 bytes)
	messageSize := uint32(4 + len(body))
	messageSizeBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(messageSizeBytes, messageSize)
	response = append(response, messageSizeBytes...)

	// correlation_id (4 bytes)
	response = append(response, correlationID...)

	// body
	response = append(response, body...)

	fmt.Printf("Sending response: message_size=%d, total_bytes=%d\n", messageSize, len(response))

	_, err := conn.Write(response)
	if err != nil {
		fmt.Println("error writing to connection: ", err.Error())
		return
	}
}

func parseCompactString(data []byte, offset int) (string, int) {
	length := int(data[offset]) - 1 // COMPACT_STRING: actual_length = encoded_length - 1
	offset++
	if length < 0 {
		return "", offset // null string
	}
	str := string(data[offset : offset+length])
	offset += length
	return str, offset
}

func handleDescribeTopicPartitions(conn net.Conn, version uint16, correlationID []byte, messageBuf []byte) {
	offset := 8 // After correlation_id

	// Parse client_id (COMPACT_STRING) - we need to skip it
	_, offset = parseCompactString(messageBuf, offset)

	// Skip TAG_BUFFER for request header
	offset++

	// Now at request body
	// Parse topics array (COMPACT_ARRAY)
	topicsArrayLength := int(messageBuf[offset]) - 1
	offset++

	fmt.Printf("Topics array length: %d\n", topicsArrayLength)

	// Parse first topic name (COMPACT_STRING)
	topicName, offset := parseCompactString(messageBuf, offset)

	fmt.Printf("Parsed topic name: '%s'\n", topicName)

	// Build response
	response := make([]byte, 0)

	// message_size placeholder (4 bytes)
	response = append(response, 0x00, 0x00, 0x00, 0x00)

	// Response header v1
	// correlation_id (4 bytes)
	response = append(response, correlationID...)

	// TAG_BUFFER for response header v1 (empty)
	response = append(response, 0x00)

	// Response body
	// throttle_time_ms (4 bytes)
	response = append(response, 0x00, 0x00, 0x00, 0x00)

	// topics COMPACT_ARRAY (1 element)
	response = append(response, 0x02) // 1 element (encoded as 2)

	// Topic entry
	// error_code (2 bytes) - UNKNOWN_TOPIC_OR_PARTITION (3)
	response = append(response, 0x00, 0x03)

	// topic_name (COMPACT_STRING)
	response = append(response, byte(len(topicName)+1)) // length + 1
	response = append(response, []byte(topicName)...)

	// topic_id (UUID - 16 bytes of zeros)
	response = append(response, make([]byte, 16)...)

	// is_internal (BOOLEAN - false)
	response = append(response, 0x00)

	// partitions COMPACT_ARRAY (0 elements)
	response = append(response, 0x01) // 0 elements (encoded as 1)

	// topic_authorized_operations (4 bytes)
	response = append(response, 0x00, 0x00, 0x00, 0x00)

	// TAG_BUFFER for topic (empty)
	response = append(response, 0x00)

	// next_cursor (NULLABLE_INT8 - null = -1 = 0xff)
	response = append(response, 0xff)

	// TAG_BUFFER for response body (empty)
	response = append(response, 0x00)

	// Update message_size (everything after the message_size field)
	messageSize := uint32(len(response) - 4)
	binary.BigEndian.PutUint32(response[0:4], messageSize)

	fmt.Printf("Sending DescribeTopicPartitions response: message_size=%d, total_bytes=%d\n", messageSize, len(response))

	_, err := conn.Write(response)
	if err != nil {
		fmt.Println("error writing to connection: ", err.Error())
		return
	}
}

func sendBasicResponse(conn net.Conn, correlationID []byte) {
	response := make([]byte, 8)
	response[0] = 0
	response[1] = 0
	response[2] = 0
	response[3] = 0
	copy(response[4:8], correlationID)

	_, err := conn.Write(response)
	if err != nil {
		fmt.Println("error writing to connection: ", err.Error())
		return
	}
}
