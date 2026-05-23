package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type EntryType byte

const (
	EntryTypePut    EntryType = 1
	EntryTypeDelete EntryType = 2
)

type WALEntry struct {
	Type  EntryType
	Key   string
	Value []byte
}

type WAL struct {
	mu       sync.Mutex
	file     *os.File
	writer   *bufio.Writer
	filePath string
}

func NewWAL(dataDir string) (*WAL, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}

	filePath := filepath.Join(dataDir, "wal.log")
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	return &WAL{
		file:     file,
		writer:   bufio.NewWriter(file),
		filePath: filePath,
	}, nil
}

func (w *WAL) AppendPut(key string, value []byte) error {
	return w.append(WALEntry{
		Type:  EntryTypePut,
		Key:   key,
		Value: value,
	})
}

func (w *WAL) AppendDelete(key string) error {
	return w.append(WALEntry{
		Type: EntryTypeDelete,
		Key:  key,
	})
}

func (w *WAL) append(entry WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	data := make([]byte, 0)
	data = append(data, byte(entry.Type))

	keyLen := uint32(len(entry.Key))
	keyLenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(keyLenBuf, keyLen)
	data = append(data, keyLenBuf...)
	data = append(data, []byte(entry.Key)...)

	if entry.Type == EntryTypePut {
		valueLen := uint32(len(entry.Value))
		valueLenBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(valueLenBuf, valueLen)
		data = append(data, valueLenBuf...)
		data = append(data, entry.Value...)
	}

	crc := crc32.ChecksumIEEE(data)
	crcBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(crcBuf, crc)

	record := append(crcBuf, data...)

	if _, err := w.writer.Write(record); err != nil {
		return err
	}

	return w.writer.Flush()
}

func (w *WAL) Replay(callback func(WALEntry) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)

	for {
		entry, err := readEntry(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := callback(entry); err != nil {
			return err
		}
	}

	return nil
}

func readEntry(reader *bufio.Reader) (WALEntry, error) {
	crcBuf := make([]byte, 4)
	if _, err := io.ReadFull(reader, crcBuf); err != nil {
		return WALEntry{}, err
	}
	expectedCRC := binary.BigEndian.Uint32(crcBuf)

	typeBuf := make([]byte, 1)
	if _, err := io.ReadFull(reader, typeBuf); err != nil {
		return WALEntry{}, err
	}
	entryType := EntryType(typeBuf[0])

	keyLenBuf := make([]byte, 4)
	if _, err := io.ReadFull(reader, keyLenBuf); err != nil {
		return WALEntry{}, err
	}
	keyLen := binary.BigEndian.Uint32(keyLenBuf)

	keyBuf := make([]byte, keyLen)
	if _, err := io.ReadFull(reader, keyBuf); err != nil {
		return WALEntry{}, err
	}
	key := string(keyBuf)

	var value []byte
	if entryType == EntryTypePut {
		valueLenBuf := make([]byte, 4)
		if _, err := io.ReadFull(reader, valueLenBuf); err != nil {
			return WALEntry{}, err
		}
		valueLen := binary.BigEndian.Uint32(valueLenBuf)

		value = make([]byte, valueLen)
		if _, err := io.ReadFull(reader, value); err != nil {
			return WALEntry{}, err
		}
	}

	data := []byte{byte(entryType)}
	data = append(data, keyLenBuf...)
	data = append(data, keyBuf...)
	if entryType == EntryTypePut {
		data = append(data, valueLenBuf...)
		data = append(data, value...)
	}

	actualCRC := crc32.ChecksumIEEE(data)
	if actualCRC != expectedCRC {
		return WALEntry{}, errors.New("CRC mismatch: corrupted WAL entry")
	}

	return WALEntry{
		Type:  entryType,
		Key:   key,
		Value: value,
	}, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Close()
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Compact() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	tempPath := w.filePath + ".tmp"
	tempFile, err := os.OpenFile(tempPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer tempFile.Close()

	latestOps := make(map[string]WALEntry)
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	for {
		entry, err := readEntry(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		latestOps[entry.Key] = entry
	}

	tempWriter := bufio.NewWriter(tempFile)
	for _, entry := range latestOps {
		data := make([]byte, 0)
		data = append(data, byte(entry.Type))

		keyLen := uint32(len(entry.Key))
		keyLenBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(keyLenBuf, keyLen)
		data = append(data, keyLenBuf...)
		data = append(data, []byte(entry.Key)...)

		if entry.Type == EntryTypePut {
			valueLen := uint32(len(entry.Value))
			valueLenBuf := make([]byte, 4)
			binary.BigEndian.PutUint32(valueLenBuf, valueLen)
			data = append(data, valueLenBuf...)
			data = append(data, entry.Value...)
		}

		crc := crc32.ChecksumIEEE(data)
		crcBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(crcBuf, crc)
		record := append(crcBuf, data...)

		if _, err := tempWriter.Write(record); err != nil {
			return err
		}
	}

	if err := tempWriter.Flush(); err != nil {
		return err
	}

	if err := w.file.Close(); err != nil {
		return err
	}

	if err := os.Rename(tempPath, w.filePath); err != nil {
		return err
	}

	file, err := os.OpenFile(w.filePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to reopen WAL: %v", err)
	}

	w.file = file
	w.writer = bufio.NewWriter(file)

	return nil
}
