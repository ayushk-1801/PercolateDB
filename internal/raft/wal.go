package raft

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	walRecordMagic uint32 = 0x50444231 // "PDB1"

	// MaxWALRecordSize bounds memory allocation when recovering a corrupt WAL.
	MaxWALRecordSize uint32 = 64 << 20
)

// WAL handles append-only log persistence with fsync support.
type WAL struct {
	mu   sync.Mutex
	f    *os.File
	path string
}

func NewWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f, path: path}, nil
}

// WriteWALRecord writes a checksummed version-1 WAL record. Legacy records
// remain readable, but all newly persisted records use this format.
func WriteWALRecord(writer io.Writer, entry []byte) error {
	if uint64(len(entry)) > uint64(MaxWALRecordSize) {
		return fmt.Errorf("WAL record is %d bytes; maximum is %d", len(entry), MaxWALRecordSize)
	}

	var header [12]byte
	binary.BigEndian.PutUint32(header[0:4], walRecordMagic)
	binary.BigEndian.PutUint32(header[4:8], uint32(len(entry)))
	binary.BigEndian.PutUint32(header[8:12], crc32.ChecksumIEEE(entry))
	if _, err := writer.Write(header[:]); err != nil {
		return err
	}
	if _, err := writer.Write(entry); err != nil {
		return err
	}
	return nil
}

func (w *WAL) AppendLog(entry []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WriteWALRecord(w.f, entry)
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Sync()
}

func (w *WAL) ReadLogRange(start, end int) ([][]byte, error) {
	entries, err := w.Load()
	if err != nil {
		return nil, err
	}
	if start < 0 {
		start = 0
	}
	if end > len(entries) {
		end = len(entries)
	}
	if start > end {
		return nil, nil
	}
	return entries[start:end], nil
}

func (w *WAL) Load() ([][]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return loadAndRepairWAL(w.f)
}

// LoadWALFile reads a WAL at path and removes only a torn final record. A
// checksum mismatch or invalid complete record is returned as corruption.
func LoadWALFile(path string) ([][]byte, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return loadAndRepairWAL(f)
}

type walLoadResult struct {
	entries    [][]byte
	validBytes int64
	tornTail   bool
}

func loadAndRepairWAL(file *os.File) ([][]byte, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	result, err := readWALRecords(file)
	if err != nil {
		return nil, err
	}
	if result.tornTail {
		if err := file.Truncate(result.validBytes); err != nil {
			return nil, fmt.Errorf("truncate torn WAL tail: %w", err)
		}
		if err := file.Sync(); err != nil {
			return nil, fmt.Errorf("sync repaired WAL: %w", err)
		}
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		return nil, err
	}
	return result.entries, nil
}

func readWALRecords(reader io.Reader) (walLoadResult, error) {
	var result walLoadResult
	var offset int64

	for {
		recordStart := offset
		var prefix [4]byte
		n, err := io.ReadFull(reader, prefix[:])
		offset += int64(n)
		if err != nil {
			switch err {
			case io.EOF:
				return result, nil
			case io.ErrUnexpectedEOF:
				result.tornTail = true
				result.validBytes = recordStart
				return result, nil
			default:
				return walLoadResult{}, err
			}
		}

		lengthField := binary.BigEndian.Uint32(prefix[:])
		length := lengthField
		var expectedChecksum uint32
		checksummed := lengthField == walRecordMagic
		if checksummed {
			var header [8]byte
			n, err := io.ReadFull(reader, header[:])
			offset += int64(n)
			if err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					result.tornTail = true
					result.validBytes = recordStart
					return result, nil
				}
				return walLoadResult{}, err
			}
			length = binary.BigEndian.Uint32(header[0:4])
			expectedChecksum = binary.BigEndian.Uint32(header[4:8])
		}
		if length > MaxWALRecordSize {
			return walLoadResult{}, fmt.Errorf("WAL record at byte %d is %d bytes; maximum is %d", recordStart, length, MaxWALRecordSize)
		}

		data := make([]byte, length)
		n, err = io.ReadFull(reader, data)
		offset += int64(n)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				result.tornTail = true
				result.validBytes = recordStart
				return result, nil
			}
			return walLoadResult{}, err
		}
		if checksummed && crc32.ChecksumIEEE(data) != expectedChecksum {
			return walLoadResult{}, fmt.Errorf("WAL checksum mismatch at byte %d", recordStart)
		}

		result.entries = append(result.entries, data)
		result.validBytes = offset
	}
}

func (w *WAL) ClearLog() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.f.Truncate(0); err != nil {
		return err
	}
	if _, err := w.f.Seek(0, 0); err != nil {
		return err
	}
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}
