package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/codecrafters-io/kafka-starter-go/internal/api"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/apiversions"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/describetopicpartitions"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/fetch"
	"github.com/codecrafters-io/kafka-starter-go/internal/api/produce"
	"github.com/codecrafters-io/kafka-starter-go/internal/metadata"
	"github.com/codecrafters-io/kafka-starter-go/internal/protocol"
	"github.com/codecrafters-io/kafka-starter-go/internal/server"
)

func main() {
	fmt.Println("Logs from your program will appear here!")

	// Read log.dirs from server.properties (passed as first argument).
	logDir := "/tmp/kraft-combined-logs" // default fallback
	if len(os.Args) > 1 {
		if dir, err := readLogDir(os.Args[1]); err == nil {
			logDir = dir
		}
	}

	// Load cluster metadata from the log file.
	meta, err := metadata.Load(logDir)
	if err != nil {
		fmt.Println("Warning: could not load cluster metadata:", err)
		meta = &metadata.ClusterMetadata{Topics: make(map[string]*metadata.TopicMetadata)}
	}

	registry := api.NewRegistry()
	registry.Register(protocol.APIKeyApiVersions, apiversions.Handle)
	registry.Register(protocol.APIKeyDescribeTopicPartitions, describetopicpartitions.NewHandler(meta))
	registry.Register(protocol.APIKeyFetch, fetch.NewHandler(meta))
	registry.Register(protocol.APIKeyProduce, produce.NewHandler(meta))

	srv := server.New("0.0.0.0:9092", registry)
	if err := srv.Start(); err != nil {
		fmt.Println("Failed to start server:", err)
		os.Exit(1)
	}
}

// readLogDir parses a Java-style properties file and returns the value of log.dirs.
func readLogDir(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if strings.TrimSpace(parts[0]) == "log.dirs" {
			return strings.TrimSpace(parts[1]), nil
		}
	}
	return "", fmt.Errorf("log.dirs not found in %s", path)
}
