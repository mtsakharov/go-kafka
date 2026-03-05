package main

import (
	"hash/crc32"
	"testing"
)

func buildMultiRecordBatch(records [][2]string) []byte {
	var encodedRecords []byte
	for _, kv := range records {
		var rec []byte
		rec = append(rec, 0x00)
		rec = putVarint(rec, 0)
		rec = putVarint(rec, 0)
		rec = putVarint(rec, int64(len(kv[0])))
		rec = append(rec, kv[0]...)
		rec = putVarint(rec, int64(len(kv[1])))
		rec = append(rec, kv[1]...)
		rec = putVarint(rec, 0)

		encodedRecords = putVarint(encodedRecords, int64(len(rec)))
		encodedRecords = append(encodedRecords, rec...)
	}

	var afterCRC []byte
	afterCRC = putInt16(afterCRC, 0)
	afterCRC = putInt32(afterCRC, int32(len(records)-1))
	afterCRC = putInt64(afterCRC, 1)
	afterCRC = putInt64(afterCRC, 1)
	afterCRC = putInt64(afterCRC, -1)
	afterCRC = putInt16(afterCRC, -1)
	afterCRC = putInt32(afterCRC, -1)
	afterCRC = putInt32(afterCRC, int32(len(records)))
	afterCRC = append(afterCRC, encodedRecords...)

	crc := crc32.Checksum(afterCRC, crc32.MakeTable(crc32.Castagnoli))
	batchLen := int32(4 + 1 + 4 + len(afterCRC))

	var batch []byte
	batch = putInt64(batch, 0)
	batch = putInt32(batch, batchLen)
	batch = putInt32(batch, 0)
	batch = append(batch, 2)
	batch = putUint32(batch, crc)
	batch = append(batch, afterCRC...)
	return batch
}

func TestParseRecordBatchReturnsLastRecord(t *testing.T) {
	batch := buildMultiRecordBatch([][2]string{
		{"k1", "v1"},
		{"k2", "v2"},
	})

	k, v := parseRecordBatch(batch)
	if k != "k2" || v != "v2" {
		t.Fatalf("unexpected last record: got %q/%q, want %q/%q", k, v, "k2", "v2")
	}
}
