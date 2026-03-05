package handler

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func makeTestBatch(marker byte) []byte {
	afterCRC := []byte{marker, marker, marker, marker}
	batchLength := int32(4 + 1 + 4 + len(afterCRC))

	batch := make([]byte, 12+batchLength)
	binary.BigEndian.PutUint32(batch[8:12], uint32(batchLength))
	batch[16] = 2 // magic
	copy(batch[21:], afterCRC)
	return batch
}

func TestReadLastRecordBatchReturnsNewestBatch(t *testing.T) {
	logDir := t.TempDir()
	dir := filepath.Join(logDir, "pear-0")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}
	path := filepath.Join(dir, "00000000000000000000.log")

	b1 := makeTestBatch(0x11)
	b2 := makeTestBatch(0x22)
	data := append(append([]byte{}, b1...), b2...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write log failed: %v", err)
	}

	got := readLastRecordBatch(logDir, "pear", 0)
	if !bytes.Equal(got, b2) {
		t.Fatalf("did not return newest batch")
	}
}

func TestReadLastRecordBatchIgnoresTrailingPartialBatch(t *testing.T) {
	logDir := t.TempDir()
	dir := filepath.Join(logDir, "pear-0")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir failed: %v", err)
	}
	path := filepath.Join(dir, "00000000000000000000.log")

	b1 := makeTestBatch(0x33)
	b2 := makeTestBatch(0x44)
	partial := b2[:len(b2)-3]
	data := append(append([]byte{}, b1...), partial...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write log failed: %v", err)
	}

	got := readLastRecordBatch(logDir, "pear", 0)
	if !bytes.Equal(got, b1) {
		t.Fatalf("expected last complete batch")
	}
}
