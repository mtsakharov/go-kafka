package metadata

import (
	"os"
	"path/filepath"
	"testing"
)

func newTestMetadata(logDir string) *ClusterMetadata {
	return &ClusterMetadata{
		LogDir:     logDir,
		Topics:     make(map[string]*TopicMetadata),
		TopicsByID: make(map[[16]byte]*TopicMetadata),
	}
}

func TestCreateTopicPersistsAndReloads(t *testing.T) {
	logDir := t.TempDir()
	cm := newTestMetadata(logDir)

	createdTopic, created, err := cm.CreateTopic("pear", 2)
	if err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}
	if !created {
		t.Fatalf("expected created=true")
	}

	metaPath := filepath.Join(logDir, "__cluster_metadata-0", "00000000000000000000.log")
	info, err := os.Stat(metaPath)
	if err != nil {
		t.Fatalf("metadata log not written: %v", err)
	}
	if info.Size() == 0 {
		t.Fatalf("metadata log is empty")
	}

	loaded, err := Load(logDir)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	got, ok := loaded.GetTopic("pear")
	if !ok {
		t.Fatalf("topic pear not found after reload")
	}
	if got.TopicID != createdTopic.TopicID {
		t.Fatalf("topic id mismatch: got=%x want=%x", got.TopicID, createdTopic.TopicID)
	}
	if len(got.Partitions) != 2 {
		t.Fatalf("partition count mismatch: got=%d want=2", len(got.Partitions))
	}
	for i, p := range got.Partitions {
		if p.PartitionIndex != int32(i) {
			t.Fatalf("partition index mismatch at %d: got=%d want=%d", i, p.PartitionIndex, i)
		}
	}
}

func TestCreateTopicAlreadyExistsDoesNotAppendMetadata(t *testing.T) {
	logDir := t.TempDir()
	cm := newTestMetadata(logDir)

	first, created, err := cm.CreateTopic("plum", 1)
	if err != nil {
		t.Fatalf("first CreateTopic failed: %v", err)
	}
	if !created {
		t.Fatalf("expected first creation")
	}

	metaPath := filepath.Join(logDir, "__cluster_metadata-0", "00000000000000000000.log")
	info1, err := os.Stat(metaPath)
	if err != nil {
		t.Fatalf("stat after first create failed: %v", err)
	}

	second, created, err := cm.CreateTopic("plum", 3)
	if err != nil {
		t.Fatalf("second CreateTopic failed: %v", err)
	}
	if created {
		t.Fatalf("expected created=false on duplicate topic")
	}
	if second.TopicID != first.TopicID {
		t.Fatalf("duplicate topic returned different id: got=%x want=%x", second.TopicID, first.TopicID)
	}

	info2, err := os.Stat(metaPath)
	if err != nil {
		t.Fatalf("stat after duplicate create failed: %v", err)
	}
	if info2.Size() != info1.Size() {
		t.Fatalf("metadata log changed on duplicate create: before=%d after=%d", info1.Size(), info2.Size())
	}
}
