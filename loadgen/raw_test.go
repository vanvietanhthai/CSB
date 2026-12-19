package main

import (
	"encoding/binary"
	"testing"
	"time"
)

// TestRawRecord kiểm tra một bản ghi được viết đúng 13 byte, đúng thứ tự và làm tròn đúng.
func TestRawRecord(t *testing.T) {
	out := make(chan []byte, 1)
	r := newRawRecorder(out)
	r.add(-1500*time.Millisecond, 130214*time.Nanosecond, kindGetHit)
	r.add(5*time.Second, 6*time.Second, kindSetOK) // SET rất chậm: không được tràn
	r.flush()
	b := <-out
	if len(b) != 2*recordSize {
		t.Fatalf("len = %d, want %d", len(b), 2*recordSize)
	}
	if got := int64(binary.LittleEndian.Uint64(b[0:8])); got != -1_500_000_000 {
		t.Errorf("offset = %d", got)
	}
	if got := binary.LittleEndian.Uint32(b[8:12]); got != 1302 { // 130.214 ns → 1302 × 100 ns
		t.Errorf("latency = %d, want 1302", got)
	}
	if b[12] != kindGetHit {
		t.Errorf("kind = %d", b[12])
	}
	if got := binary.LittleEndian.Uint32(b[13+8 : 13+12]); got != 60_000_000 { // 6 s
		t.Errorf("latency = %d, want 60000000", got)
	}
}
