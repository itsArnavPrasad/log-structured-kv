package encoding

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRecordRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		rec  Record
	}{
		{
			name: "put record",
			rec:  Record{SeqNo: 1, Key: []byte("hello"), Value: []byte("world"), Type: RecordPut},
		},
		{
			name: "delete record (tombstone)",
			rec:  Record{SeqNo: 42, Key: []byte("deleted-key"), Value: nil, Type: RecordDelete},
		},
		{
			name: "large value 4KB",
			rec:  Record{SeqNo: 100, Key: []byte("k"), Value: bytes.Repeat([]byte("x"), 4096), Type: RecordPut},
		},
		{
			name: "empty value",
			rec:  Record{SeqNo: 0, Key: []byte("empty-val"), Value: []byte{}, Type: RecordPut},
		},
		{
			name: "zero seq no",
			rec:  Record{SeqNo: 0, Key: []byte("zero"), Value: []byte("seq"), Type: RecordPut},
		},
		{
			name: "max seq no",
			rec:  Record{SeqNo: ^uint64(0), Key: []byte("max"), Value: []byte("seq"), Type: RecordPut},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := tt.rec.Encode(&buf); err != nil {
				t.Fatalf("Encode: %v", err)
			}

			got, err := Decode(&buf)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}

			if got.SeqNo != tt.rec.SeqNo {
				t.Errorf("SeqNo: got %d, want %d", got.SeqNo, tt.rec.SeqNo)
			}
			if !bytes.Equal(got.Key, tt.rec.Key) {
				t.Errorf("Key: got %q, want %q", got.Key, tt.rec.Key)
			}
			if !bytes.Equal(got.Value, tt.rec.Value) {
				t.Errorf("Value: got %q, want %q", got.Value, tt.rec.Value)
			}
			if got.Type != tt.rec.Type {
				t.Errorf("Type: got %v, want %v", got.Type, tt.rec.Type)
			}
		})
	}
}

func TestDecodeRejectsCRCMismatch(t *testing.T) {
	rec := Record{SeqNo: 1, Key: []byte("key"), Value: []byte("val"), Type: RecordPut}
	var buf bytes.Buffer
	if err := rec.Encode(&buf); err != nil {
		t.Fatal(err)
	}

	data := buf.Bytes()
	// Flip a bit in the payload (past the CRC field itself)
	data[10] ^= 0xFF

	_, err := Decode(bytes.NewReader(data))
	if err == nil {
		t.Fatal("expected CRC error, got nil")
	}
}

func TestDecodeEOFOnEmptyReader(t *testing.T) {
	_, err := Decode(bytes.NewReader([]byte{}))
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected EOF-family error, got %v", err)
	}
}

func TestDecodeUnexpectedEOFOnPartialHeader(t *testing.T) {
	// Write only 10 of the 20-byte header
	_, err := Decode(bytes.NewReader(make([]byte, 10)))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected io.ErrUnexpectedEOF, got %v", err)
	}
}

func TestMultipleRecordsSequential(t *testing.T) {
	var buf bytes.Buffer
	records := []Record{
		{SeqNo: 1, Key: []byte("a"), Value: []byte("1"), Type: RecordPut},
		{SeqNo: 2, Key: []byte("b"), Value: nil, Type: RecordDelete},
		{SeqNo: 3, Key: []byte("c"), Value: []byte("33333"), Type: RecordPut},
	}

	for _, r := range records {
		if err := r.Encode(&buf); err != nil {
			t.Fatalf("encode: %v", err)
		}
	}

	for i, want := range records {
		got, err := Decode(&buf)
		if err != nil {
			t.Fatalf("record %d: decode: %v", i, err)
		}
		if got.SeqNo != want.SeqNo {
			t.Errorf("record %d: SeqNo mismatch: got %d want %d", i, got.SeqNo, want.SeqNo)
		}
		if !bytes.Equal(got.Key, want.Key) {
			t.Errorf("record %d: Key mismatch", i)
		}
	}

	// Next read should be EOF
	_, err := Decode(&buf)
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF after last record, got %v", err)
	}
}

func TestEncodedSizeMatchesActual(t *testing.T) {
	rec := Record{SeqNo: 99, Key: []byte("testkey"), Value: []byte("testvalue"), Type: RecordPut}
	var buf bytes.Buffer
	if err := rec.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != rec.EncodedSize() {
		t.Errorf("EncodedSize: got %d, actual %d", rec.EncodedSize(), buf.Len())
	}
}
