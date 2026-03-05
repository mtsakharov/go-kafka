package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/mtsakharov/go-kafka/internal/handler"
	"github.com/mtsakharov/go-kafka/internal/metadata"
	"github.com/mtsakharov/go-kafka/internal/protocol"
	"github.com/mtsakharov/go-kafka/internal/server"
)

func main() {
	fmt.Println("Logs from your program will appear here!")

	logDir := "/tmp/kraft-combined-logs"
	if len(os.Args) > 1 {
		if dir, err := readLogDir(os.Args[1]); err == nil {
			logDir = dir
		}
	}

	meta, err := metadata.Load(logDir)
	if err != nil {
		fmt.Println("Warning: could not load cluster metadata:", err)
		meta = &metadata.ClusterMetadata{
			LogDir:     logDir,
			Topics:     make(map[string]*metadata.TopicMetadata),
			TopicsByID: make(map[[16]byte]*metadata.TopicMetadata),
		}
	}

	registry := handler.NewRegistry()
	registry.Register(protocol.APIKeyApiVersions, handler.HandleApiVersions)
	registry.Register(protocol.APIKeyCreateTopics, handler.NewCreateTopicsHandler(meta))
	registry.Register(protocol.APIKeyDescribeTopicPartitions, handler.NewDescribeTopicsHandler(meta))
	registry.Register(protocol.APIKeyFetch, handler.NewFetchHandler(meta))
	registry.Register(protocol.APIKeyProduce, handler.NewProduceHandler(meta))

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
