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

		// Check if this is an ApiVersions request (API Key 18)
		if requestAPIKey == 18 {
			handleApiVersions(conn, requestAPIVersion, correlationID)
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

	// api_keys COMPACT_ARRAY
	// COMPACT_ARRAY length is encoded as length + 1
	// We have 2 elements, so we encode 3
	body = append(body, 0x03) // array length: 2 elements (encoded as 3)

	// First API entry: ApiVersions (API key 18)
	// api_key (2 bytes)
	apiKeyBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(apiKeyBytes, 18) // ApiVersions
	body = append(body, apiKeyBytes...)

	// min_version (2 bytes)
	minVersionBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(minVersionBytes, 0)
	body = append(body, minVersionBytes...)

	// max_version (2 bytes)
	maxVersionBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(maxVersionBytes, 4)
	body = append(body, maxVersionBytes...)

	// TAG_BUFFER for api_keys entry (empty)
	body = append(body, 0x00)

	// Second API entry: DescribeTopicPartitions (API key 75)
	// api_key (2 bytes)
	apiKeyBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(apiKeyBytes2, 75) // DescribeTopicPartitions
	body = append(body, apiKeyBytes2...)

	// min_version (2 bytes)
	minVersionBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(minVersionBytes2, 0)
	body = append(body, minVersionBytes2...)

	// max_version (2 bytes)
	maxVersionBytes2 := make([]byte, 2)
	binary.BigEndian.PutUint16(maxVersionBytes2, 0)
	body = append(body, maxVersionBytes2...)

	// TAG_BUFFER for api_keys entry (empty)
	body = append(body, 0x00)

	// throttle_time_ms (4 bytes)
	throttleTimeBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(throttleTimeBytes, 0)
	body = append(body, throttleTimeBytes...)

	// TAG_BUFFER for response (empty)
	body = append(body, 0x00)

	// Build complete response with header
	response := make([]byte, 0)

	// message_size (4 bytes) = correlation_id (4) + body length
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

func sendBasicResponse(conn net.Conn, correlationID []byte) {
	// Build response: message_size (4 bytes) + correlation_id (4 bytes)
	response := make([]byte, 8)
	response[0] = 0 // message_size: 0 (any value works)
	response[1] = 0
	response[2] = 0
	response[3] = 0
	copy(response[4:8], correlationID) // Copy the correlation_id from request

	_, err := conn.Write(response)
	if err != nil {
		fmt.Println("error writing to connection: ", err.Error())
		return
	}
}
