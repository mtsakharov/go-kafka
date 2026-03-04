package server

import (
	"fmt"
	"net"
	"os"

	"github.com/codecrafters-io/kafka-starter-go/internal/api"
)

// Server is a Kafka-compatible TCP server.
type Server struct {
	addr     string
	registry *api.Registry
}

// New creates a Server that will listen on addr and route requests via registry.
func New(addr string, registry *api.Registry) *Server {
	return &Server{addr: addr, registry: registry}
}

// Start begins listening for connections. It blocks forever.
func (s *Server) Start() error {
	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to bind to %s: %w", s.addr, err)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("error accepting connection:", err.Error())
			os.Exit(1)
		}

		go s.handleConnection(conn)
	}
}
