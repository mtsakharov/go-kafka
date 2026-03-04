package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
)

var _ = net.Listen
var _ = os.Exit

func main() {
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

	for {
		// Read the message size (4 bytes)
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

		// Read the rest of the message
		messageBuf := make([]byte, messageSize)
		_, err = io.ReadFull(conn, messageBuf)
		if err != nil {
			fmt.Println("error reading message: ", err.Error())
			return
		}

		// Debug: print the entire message in hex
		fmt.Printf("Message hex: % x\n", messageBuf)

		// Parse request header
		requestAPIKey := binary.BigEndian.Uint16(messageBuf[0:2])
		requestAPIVersion := binary.BigEndian.Uint16(messageBuf[2:4])
		correlationID := binary.BigEndian.Uint32(messageBuf[4:8])

		fmt.Printf("API Key: %d, API Version: %d, Correlation ID: %d\n",
			requestAPIKey, requestAPIVersion, correlationID)

		// Route to appropriate handler
		if requestAPIKey == 18 {
			handleApiVersions(conn, requestAPIVersion, messageBuf[4:8])
		} else if requestAPIKey == 75 {
			handleDescribeTopicPartitions(conn, requestAPIVersion, messageBuf[4:8], messageBuf)
		} else {
			sendBasicResponse(conn, messageBuf[4:8])
		}
	}
}

func handleApiVersions(conn net.Conn, version uint16, correlationID []byte) {
	var errorCode int16 = 0

	if version > 4 {
		errorCode = 35
	}

	body := make([]byte, 0)

	// error_code
	errorCodeBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(errorCodeBytes, uint16(errorCode))
	body = append(body, errorCodeBytes...)

	// api_keys array (2 elements)
	body = append(body, 0x03)

	// ApiVersions
	body = append(body, 0x00, 0x12) // API key 18
	body = append(body, 0x00, 0x00) // min version 0
	body = append(body, 0x00, 0x04) // max version 4
	body = append(body, 0x00)       // TAG_BUFFER

	// DescribeTopicPartitions
	body = append(body, 0x00, 0x4b) // API key 75
	body = append(body, 0x00, 0x00) // min version 0
	body = append(body, 0x00, 0x00) // max version 0
	body = append(body, 0x00)       // TAG_BUFFER

	// throttle_time_ms
	body = append(body, 0x00, 0x00, 0x00, 0x00)

	// TAG_BUFFER
	body = append(body, 0x00)

	// Build response
	response := make([]byte, 0)

	// message_size
	messageSize := uint32(4 + len(body))
	messageSizeBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(messageSizeBytes, messageSize)
	response = append(response, messageSizeBytes...)

	// correlation_id
	response = append(response, correlationID...)

	// body
	response = append(response, body...)

	conn.Write(response)
}

func handleDescribeTopicPartitions(conn net.Conn, version uint16, correlationID []byte, messageBuf []byte) {
	// Let's parse carefully by examining each byte
	offset := 8 // After correlation_id

	fmt.Printf("Parsing from offset %d\n", offset)
	fmt.Printf("Bytes at offset: % x\n", messageBuf[offset:offset+10])

	// For DescribeTopicPartitions v0, the request header is:
	// request_api_key (2) + request_api_version (2) + correlation_id (4) + client_id (COMPACT_STRING) + TAG_BUFFER (1)

	// Parse client_id (COMPACT_STRING)
	clientIdLen := int(messageBuf[offset])
	fmt.Printf("Client ID length byte: %d (actual length: %d)\n", clientIdLen, clientIdLen-1)
	offset++

	if clientIdLen > 1 {
		clientId := string(messageBuf[offset : offset+clientIdLen-1])
		fmt.Printf("Client ID: %s\n", clientId)
		offset += clientIdLen - 1
	}

	// TAG_BUFFER for request header
	tagBuf := messageBuf[offset]
	fmt.Printf("Request header TAG_BUFFER: %d\n", tagBuf)
	offset++

	fmt.Printf("Now at offset %d (request body start)\n", offset)
	fmt.Printf("Bytes: % x\n", messageBuf[offset:])

	// Parse topics array (COMPACT_ARRAY)
	topicsLen := int(messageBuf[offset])
	fmt.Printf("Topics array length byte: %d (actual length: %d)\n", topicsLen, topicsLen-1)
	offset++

	// Parse topic name (COMPACT_STRING)
	topicNameLen := int(messageBuf[offset])
	fmt.Printf("Topic name length byte: %d (actual length: %d)\n", topicNameLen, topicNameLen-1)
	offset++

	topicName := string(messageBuf[offset : offset+topicNameLen-1])
	fmt.Printf("Topic name: '%s'\n", topicName)

	// Build response
	response := make([]byte, 0)

	// message_size placeholder
	response = append(response, 0x00, 0x00, 0x00, 0x00)

	// Response header v1
	response = append(response, correlationID...) // correlation_id
	response = append(response, 0x00)             // TAG_BUFFER

	// Response body
	response = append(response, 0x00, 0x00, 0x00, 0x00) // throttle_time_ms
	response = append(response, 0x02)                   // topics array (1 element)

	// Topic entry
	response = append(response, 0x00, 0x03) // error_code: 3 (UNKNOWN_TOPIC_OR_PARTITION)

	// topic_name (COMPACT_STRING)
	response = append(response, byte(len(topicName)+1))
	response = append(response, []byte(topicName)...)

	// topic_id (16 bytes of zeros)
	response = append(response, make([]byte, 16)...)

	// is_internal
	response = append(response, 0x00)

	// partitions array (0 elements)
	response = append(response, 0x01)

	// topic_authorized_operations
	response = append(response, 0x00, 0x00, 0x00, 0x00)

	// TAG_BUFFER for topic
	response = append(response, 0x00)

	// next_cursor (-1 for null)
	response = append(response, 0xff)

	// TAG_BUFFER for response
	response = append(response, 0x00)

	// Update message_size
	messageSize := uint32(len(response) - 4)
	binary.BigEndian.PutUint32(response[0:4], messageSize)

	fmt.Printf("Sending response: %d bytes (message_size=%d)\n", len(response), messageSize)
	fmt.Printf("Response hex: % x\n", response)

	conn.Write(response)
}

func sendBasicResponse(conn net.Conn, correlationID []byte) {
	response := make([]byte, 8)
	copy(response[4:8], correlationID)
	conn.Write(response)
}
