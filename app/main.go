package main

import (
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

	// Extract correlation_id from the request
	// Offset: 4 (message_size) + 2 (request_api_key) + 2 (request_api_version) = 8
	correlationID := buf[8:12]

	// Build response: message_size (4 bytes) + correlation_id (4 bytes)
	response := make([]byte, 8)
	response[0] = 0 // message_size: 0 (any value works)
	response[1] = 0
	response[2] = 0
	response[3] = 0
	copy(response[4:8], correlationID) // Copy the correlation_id from request

	_, err = conn.Write(response)
	if err != nil {
		fmt.Println("error writing to connection: ", err.Error())
		return
	}
}
