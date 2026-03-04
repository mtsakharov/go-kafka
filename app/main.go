package main

import (
	"encoding/binary"
	"fmt"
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
	buf := make([]byte, 1024)
	_, err := conn.Read(buf)
	if err != nil {
		fmt.Println("error reading from connection: ", err.Error())
		return
	}

	// Parse request header
	// message_size is at bytes 0-3 (we can skip it)
	requestAPIKey := binary.BigEndian.Uint16(buf[4:6])
	requestAPIVersion := binary.BigEndian.Uint16(buf[6:8])
	correlationID := buf[8:12]

	fmt.Printf("API Key: %d, API Version: %d\n", requestAPIKey, requestAPIVersion)

	// Check if this is an ApiVersions request (API Key 18)
	if requestAPIKey == 18 {
		handleApiVersions(conn, requestAPIVersion, correlationID)
	} else {
		// For other APIs, send basic response
		sendBasicResponse(conn, correlationID)
	}
}

func handleApiVersions(conn net.Conn, version uint16, correlationID []byte) {
	var errorCode int16 = 0

	// Check if the version is supported (we support versions 0-4)
	if version < 0 || version > 4 {
		errorCode = 35 // UNSUPPORTED_VERSION
	}

	// Build response
	response := make([]byte, 8)

	// message_size (4 bytes) - set to 0 for now
	binary.BigEndian.PutUint32(response[0:4], 0)

	// correlation_id (4 bytes)
	copy(response[4:8], correlationID)

	// error_code (2 bytes) - this is the response body
	errorCodeBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(errorCodeBytes, uint16(errorCode))

	response = append(response, errorCodeBytes...)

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
