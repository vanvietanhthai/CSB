package main

import (
	"encoding/binary"
	"testing"
	"time"
)

// TestRawRecord checks that a record is exactly 17 bytes, in the right order, not rounded.
func TestRawRecord(t *testing.T) {
	out := make(chan []byte, 1)
	r := newRawRecorder(out)
	r.add(-1500*time.Millisecond, 130214*time.Nanosecond, kindGetHit)
	r.add(5*time.Second, 6*time.Second, kindSetOK) // very slow SET: still stored correctly
	r.flush()
	b := <-out
	if len(b) != 2*recordSize {
		t.Fatalf("len = %d, want %d", len(b), 2*recordSize)
	}
	if got := int64(binary.LittleEndian.Uint64(b[0:8])); got != -1_500_000_000 {
		t.Errorf("offset = %d", got)
	}
	if got := binary.LittleEndian.Uint64(b[8:16]); got != 130214 { // exact to the nanosecond
		t.Errorf("latency = %d, want 130214", got)
	}
	if b[16] != kindGetHit {
		t.Errorf("kind = %d", b[16])
	}
	second := b[recordSize:]
	if got := binary.LittleEndian.Uint64(second[8:16]); got != 6_000_000_000 { // 6 s
		t.Errorf("latency = %d, want 6000000000", got)
	}
	if second[16] != kindSetOK {
		t.Errorf("kind = %d", second[16])
	}
}
