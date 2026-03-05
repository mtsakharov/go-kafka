// Package handler implements Kafka API request handlers.
//
// Each file contains one handler:
//   - apiversions.go  — ApiVersions (key 18): advertises supported API versions
//   - createtopics.go — CreateTopics (key 19): creates topic metadata in-memory
//   - describetopics.go — DescribeTopicPartitions (key 75): topic/partition metadata
//   - fetch.go        — Fetch (key 1): reads RecordBatch bytes from partition log files
//   - produce.go      — Produce (key 0): validates topic/partition and appends to log
//
// Handlers are registered via [Registry] and dispatched by the server using [HandlerFunc].
package handler

import "github.com/mtsakharov/go-kafka/internal/protocol"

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
func (r *Registry) Register(apiKey int16, h HandlerFunc) {
	r.handlers[apiKey] = h
}

// Get returns the handler for the given API key, or nil if none is registered.
func (r *Registry) Get(apiKey int16) HandlerFunc {
	return r.handlers[apiKey]
}
