package main

import (
	"bufio"
	"encoding/binary"
	"io"
	"time"
)

// The raw file records EVERY request, with no grouping and no rounding.
// Aggregation happens offline, because an aggregation done at measurement time
// cannot be undone (cf. Bermbach et al., chapter 8.4).
//
// Each request is one 17-byte record, binary, little-endian:
//
//	byte 0..7   offset_ns   int64   when the request STARTED, relative to measureStart (ns).
//	                                Negative = the request belongs to the warmup.
//	byte 8..15  latency_ns  uint64  latency, exactly the nanoseconds Go measured, not rounded.
//	byte 16     kind        uint8   request type, see the kind... constants below.
//
// Read it in Python:
//
//	np.fromfile(path, dtype=[("offset_ns","<i8"),("latency_ns","<u8"),("kind","u1")])
const recordSize = 17

const (
	kindSetOK   = 0 // SET succeeded
	kindGetHit  = 1 // GET succeeded, key exists in Redis
	kindGetMiss = 2 // GET succeeded, but the key does not exist (redis.Nil)
	kindSetErr  = 3 // SET failed
	kindGetErr  = 4 // GET failed
)

// recordsPerPackage is the number of records in one package (about 70 KB).
// A worker fills a package in memory and hands it over only when it is full;
// handing over single records would add synchronization cost per request.
const recordsPerPackage = 4096

// rawRecorder is the per-worker record buffer. It is used by ONE goroutine only,
// so it needs no mutex.
type rawRecorder struct {
	buf []byte        // package currently being filled
	out chan<- []byte // queue to the writer goroutine
}

func newRawRecorder(out chan<- []byte) *rawRecorder {
	return &rawRecorder{buf: make([]byte, 0, recordsPerPackage*recordSize), out: out}
}

// add writes one request into the package. A full package is sent and a new one started.
func (r *rawRecorder) add(offset, latency time.Duration, kind byte) {
	r.buf = binary.LittleEndian.AppendUint64(r.buf, uint64(offset))
	r.buf = binary.LittleEndian.AppendUint64(r.buf, uint64(latency))
	r.buf = append(r.buf, kind)

	if len(r.buf) == cap(r.buf) {
		r.out <- r.buf
		r.buf = make([]byte, 0, recordsPerPackage*recordSize)
	}
}

// flush sends the last (not full) package when the worker stops.
func (r *rawRecorder) flush() {
	if len(r.buf) > 0 {
		r.out <- r.buf
		r.buf = nil
	}
}

// rawWriter runs in ONE separate goroutine: it takes packages from the queue and
// writes them to the file, so workers never block on disk writes.
// It runs until the queue is closed and all remaining packages are written.
func rawWriter(w io.Writer, in <-chan []byte) error {
	bw := bufio.NewWriterSize(w, 1<<20) // 1 MB buffer, writes to disk in large blocks
	var firstErr error
	for pkg := range in {
		// After an error, keep receiving (and dropping) packages so the workers do not get stuck.
		if firstErr == nil {
			_, firstErr = bw.Write(pkg)
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return bw.Flush()
}

// rawKind turns (GET or SET, error or not, miss or not) into one kind byte.
func rawKind(isGet, miss bool, err error) byte {
	switch {
	case isGet && err != nil:
		return kindGetErr
	case isGet && miss:
		return kindGetMiss
	case isGet:
		return kindGetHit
	case err != nil:
		return kindSetErr
	default:
		return kindSetOK
	}
}
