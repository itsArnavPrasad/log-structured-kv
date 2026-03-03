package encoding

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// RecordType distinguishes a live value from a deletion marker (tombstone).
type RecordType uint8

const (
	RecordPut    RecordType = 1
	RecordDelete RecordType = 2
)

// Record is the fundamental on-disk unit for both WAL entries and SSTable key-value pairs.
//
// On-disk layout:
//
//	[crc32 4B][seq_no 8B][key_len 4B][val_len 4B][key bytes][val bytes][type 1B]
//
// The CRC covers everything after the first 4 bytes (seq_no through type).
// This catches both bit-rot and torn writes at record boundaries.
type Record struct {
	SeqNo uint64
	Key   []byte
	Value []byte
	Type  RecordType
}

const fixedHeaderSize = 4 + 8 + 4 + 4 // crc(4) + seq(8) + key_len(4) + val_len(4)

// EncodedSize returns the total number of bytes Encode will write for r.
func (r *Record) EncodedSize() int {
	return fixedHeaderSize + len(r.Key) + len(r.Value) + 1
}

// Encode serializes r into w, prepending a CRC32 checksum.
// The write is atomic — either all bytes are written or an error is returned.
func (r *Record) Encode(w io.Writer) error {
	keyLen := len(r.Key)
	valLen := len(r.Value)

	// Allocate the whole record as one buffer to guarantee a single write call.
	buf := make([]byte, fixedHeaderSize+keyLen+valLen+1)

	binary.LittleEndian.PutUint64(buf[4:], r.SeqNo)
	binary.LittleEndian.PutUint32(buf[12:], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[16:], uint32(valLen))
	copy(buf[20:20+keyLen], r.Key)
	copy(buf[20+keyLen:20+keyLen+valLen], r.Value)
	buf[20+keyLen+valLen] = byte(r.Type)

	// CRC covers everything past the 4-byte CRC field.
	checksum := crc32.ChecksumIEEE(buf[4:])
	binary.LittleEndian.PutUint32(buf[0:], checksum)

	_, err := w.Write(buf)
	return err
}

// Decode reads exactly one Record from r, verifying the CRC32.
// Returns io.EOF if r is at end-of-stream with no bytes read.
// Returns io.ErrUnexpectedEOF if the stream ends mid-record (partial/torn write).
func Decode(r io.Reader) (*Record, error) {
	header := make([]byte, fixedHeaderSize)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err // io.EOF or io.ErrUnexpectedEOF
	}

	storedCRC := binary.LittleEndian.Uint32(header[0:])
	seqNo := binary.LittleEndian.Uint64(header[4:])
	keyLen := int(binary.LittleEndian.Uint32(header[12:]))
	valLen := int(binary.LittleEndian.Uint32(header[16:]))

	if keyLen < 0 || valLen < 0 || keyLen > 1<<24 || valLen > 1<<30 {
		return nil, fmt.Errorf("encoding: implausible record lengths key=%d val=%d", keyLen, valLen)
	}

	body := make([]byte, keyLen+valLen+1)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, fmt.Errorf("encoding: truncated record body: %w", err)
	}

	// Recompute CRC over [seq_no | key_len | val_len | key | val | type]
	crcInput := make([]byte, (fixedHeaderSize-4)+len(body))
	copy(crcInput, header[4:])
	copy(crcInput[fixedHeaderSize-4:], body)

	computedCRC := crc32.ChecksumIEEE(crcInput)
	if storedCRC != computedCRC {
		return nil, fmt.Errorf("encoding: CRC mismatch — stored=%08x computed=%08x (disk corruption or torn write)",
			storedCRC, computedCRC)
	}

	return &Record{
		SeqNo: seqNo,
		Key:   body[:keyLen],
		Value: body[keyLen : keyLen+valLen],
		Type:  RecordType(body[keyLen+valLen]),
	}, nil
}
