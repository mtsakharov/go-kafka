package api

import "github.com/codecrafters-io/kafka-starter-go/internal/protocol"

// HandlerFunc processes a Kafka request and returns the complete response bytes
// (including the 4-byte message size prefix).
type HandlerFunc func(header protocol.RequestHeader, payload []byte) []byte

// Registry maps API keys to their handlers.
type Registry struct {
	handlers map[int16]HandlerFunc
}

// NewRegistry creates an empty handler registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[int16]HandlerFunc)}
}

// Register adds a handler for the given API key.
func (r *Registry) Register(apiKey int16, handler HandlerFunc) {
	r.handlers[apiKey] = handler
}

// Get returns the handler for the given API key, or nil if none is registered.
func (r *Registry) Get(apiKey int16) HandlerFunc {
	return r.handlers[apiKey]
}
