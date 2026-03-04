package main

import (
	"fmt"
	"os"

	"github.com/codecrafters-io/kafka-starter-go/internal/api"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/apiversions"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/describetopicpartitions"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
	"github.com/codecrafters-io/kafka-starter-go/internal/server"
)

func main() {
	fmt.Println("Logs from your program will appear here!")

	registry := api.NewRegistry()
	registry.Register(protocol.APIKeyApiVersions, apiversions.Handle)
	registry.Register(protocol.APIKeyDescribeTopicPartitions, describetopicpartitions.Handle)

	srv := server.New("0.0.0.0:9092", registry)
	if err := srv.Start(); err != nil {
		fmt.Println("Failed to start server:", err)
		os.Exit(1)
	}
}
