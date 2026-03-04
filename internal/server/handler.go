package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"

	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
)

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		// Read message size (4 bytes, big-endian)
		sizeBuf := make([]byte, 4)
		if _, err := io.ReadFull(conn, sizeBuf); err != nil {
			if err == io.EOF {
				fmt.Println("Client closed connection")
				return
			}
			fmt.Println("error reading message size:", err.Error())
			return
		}

		messageSize := binary.BigEndian.Uint32(sizeBuf)
		fmt.Printf("Reading message of size: %d\n", messageSize)

		// Read full message body
		payload := make([]byte, messageSize)
		if _, err := io.ReadFull(conn, payload); err != nil {
			fmt.Println("error reading message:", err.Error())
			return
		}

		fmt.Printf("Message hex: % x\n", payload)

		header := protocol.ParseRequestHeader(payload)
		fmt.Printf("API Key: %d, API Version: %d, Correlation ID: %d\n",
			header.APIKey, header.APIVersion, header.CorrelationID)

		// Route to registered handler
		handler := s.registry.Get(header.APIKey)
		if handler != nil {
			conn.Write(handler(header, payload))
		} else {
			conn.Write(s.unknownAPIResponse(header))
		}
	}
}

// unknownAPIResponse returns a minimal response with just the correlation ID.
func (s *Server) unknownAPIResponse(header protocol.RequestHeader) []byte {
	resp := make([]byte, 8)
	binary.BigEndian.PutUint32(resp[4:8], uint32(header.CorrelationID))
	return resp
}
