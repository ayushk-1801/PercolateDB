package raft

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestWALLoadIgnoresTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}

	writeEntry := func(data []byte) {
		var sz [4]byte
		binary.BigEndian.PutUint32(sz[:], uint32(len(data)))
		if _, err := f.Write(sz[:]); err != nil {
			t.Fatalf("write size: %v", err)
		}
		if _, err := f.Write(data); err != nil {
			t.Fatalf("write data: %v", err)
		}
	}

	writeEntry([]byte("ok"))
	var truncatedSize [4]byte
	binary.BigEndian.PutUint32(truncatedSize[:], 5)
	if _, err := f.Write(truncatedSize[:]); err != nil {
		t.Fatalf("write truncated size: %v", err)
	}
	if _, err := f.Write([]byte("xy")); err != nil {
		t.Fatalf("write truncated data: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close wal seed file: %v", err)
	}

	wal, err := NewWAL(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	entries, err := wal.Load()
	if err != nil {
		t.Fatalf("load wal: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected one intact entry, got %d", len(entries))
	}
	if string(entries[0]) != "ok" {
		t.Fatalf("expected intact entry %q, got %q", "ok", string(entries[0]))
	}
	if err := wal.AppendLog([]byte("after-repair")); err != nil {
		t.Fatalf("append after repair: %v", err)
	}
	entries, err = wal.Load()
	if err != nil {
		t.Fatalf("load after repair: %v", err)
	}
	if len(entries) != 2 || string(entries[1]) != "after-repair" {
		t.Fatalf("entries after repair = %q; want intact entries", entries)
	}
}

func TestWALRejectsChecksumMismatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.bin")
	wal, err := NewWAL(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	if err := wal.AppendLog([]byte("intact")); err != nil {
		t.Fatalf("append log: %v", err)
	}
	if err := wal.Sync(); err != nil {
		t.Fatalf("sync wal: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("corrupt wal: %v", err)
	}

	wal, err = NewWAL(path)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer wal.Close()
	if _, err := wal.Load(); err == nil {
		t.Fatal("Load accepted a record with a checksum mismatch")
	}
}

func TestWALRejectsOversizedRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.bin")
	var header [12]byte
	binary.BigEndian.PutUint32(header[0:4], walRecordMagic)
	binary.BigEndian.PutUint32(header[4:8], MaxWALRecordSize+1)
	if err := os.WriteFile(path, header[:], 0644); err != nil {
		t.Fatalf("write oversized header: %v", err)
	}

	wal, err := NewWAL(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer wal.Close()
	if _, err := wal.Load(); err == nil {
		t.Fatal("Load accepted an oversized WAL record")
	}
}
