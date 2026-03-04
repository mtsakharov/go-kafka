package fetch

import "github.com/codecrafters-io/kafka-starter-go/internal/protocol"

// Handle processes an Fetch request (API key 1).
func Handle(header protocol.RequestHeader, _ []byte) []byte {
	rb := protocol.NewResponseBuilder(header.CorrelationID)
	rb.TagBuffer()
	rb.PutInt32(0)
	rb.PutInt16(0)
	rb.PutInt32(0)
	rb.PutCompactArrayLen(0)
	rb.TagBuffer()

	return rb.Build()
}
