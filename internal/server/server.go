// Package server implements the Kafka TCP server.
//
// [Server] listens on a TCP address, accepts connections, and for each
// connection reads a stream of length-framed Kafka messages. Each message is
// dispatched to the appropriate [handler.HandlerFunc] via the [handler.Registry].
//
// Message framing: [INT32 big-endian size][payload bytes].
package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"

	"github.com/mtsakharov/go-kafka/internal/handler"
	"github.com/mtsakharov/go-kafka/internal/protocol"
)

// Server is a Kafka-compatible TCP server.
type Server struct {
	addr     string
	registry *handler.Registry
}

// New creates a Server that listens on addr and routes requests via registry.
func New(addr string, registry *handler.Registry) *Server {
	return &Server{addr: addr, registry: registry}
}

// Start listens for incoming connections. It blocks forever.
func (s *Server) Start() error {
	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to bind to %s: %w", s.addr, err)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("error accepting connection:", err)
			os.Exit(1)
		}
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()

	for {
		sizeBuf := make([]byte, 4)
		if _, err := io.ReadFull(conn, sizeBuf); err != nil {
			if err != io.EOF {
				fmt.Println("error reading message size:", err)
			}
			return
		}

		messageSize := binary.BigEndian.Uint32(sizeBuf)
		fmt.Printf("Reading message of size: %d\n", messageSize)

		payload := make([]byte, messageSize)
		if _, err := io.ReadFull(conn, payload); err != nil {
			fmt.Println("error reading message:", err)
			return
		}

		fmt.Printf("Message hex: % x\n", payload)

		hdr := protocol.ParseRequestHeader(payload)
		fmt.Printf("API Key: %d, API Version: %d, Correlation ID: %d\n",
			hdr.APIKey, hdr.APIVersion, hdr.CorrelationID)

		if h := s.registry.Get(hdr.APIKey); h != nil {
			conn.Write(h(hdr, payload))
		} else {
			conn.Write(unknownAPIResponse(hdr))
		}
	}
}

// unknownAPIResponse returns a minimal response with just the correlation ID.
func unknownAPIResponse(hdr protocol.RequestHeader) []byte {
	resp := make([]byte, 8)
	binary.BigEndian.PutUint32(resp[4:8], uint32(hdr.CorrelationID))
	return resp
}
