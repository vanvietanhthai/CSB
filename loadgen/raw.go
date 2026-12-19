package main

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
	"time"
)

// File thô (raw) ghi lại TỪNG request, không gom nhóm, không làm tròn.
// Theo sách Bermbach et al., chương 8.4: nên lưu kết quả chi tiết nhất có thể,
// rồi mới tổng hợp sau (offline), vì tổng hợp sai thì không sửa lại được.
//
// Mỗi request là một bản ghi 13 byte, kiểu nhị phân little-endian:
//
//	byte 0..7   offset_ns   int64   lúc request BẮT ĐẦU, tính từ measureStart (ns).
//	                                Âm = request thuộc warmup.
//	byte 8..11  latency     uint32  latency, đơn vị 100 ns (0,1µs), làm tròn tới số gần nhất.
//	                                Ví dụ 130.214 ns → 1302. Tối đa ~429 giây, lớn hơn
//	                                nhiều so với timeout 5 giây, nên không bao giờ bị tràn.
//	byte 12     kind        uint8   loại request, xem các hằng số kind... bên dưới.
//
// Đọc bằng Python:
//
//	np.fromfile(path, dtype=[("offset_ns","<i8"),("latency_100ns","<u4"),("kind","u1")])
const recordSize = 13

// latencyUnit là đơn vị lưu latency trong file: 100 ns.
const latencyUnit = 100 * time.Nanosecond

const (
	kindSetOK   = 0 // SET thành công
	kindGetHit  = 1 // GET thành công, key có trong Redis
	kindGetMiss = 2 // GET thành công, nhưng key không có (redis.Nil)
	kindSetErr  = 3 // SET bị lỗi
	kindGetErr  = 4 // GET bị lỗi
)

// recordsPerPackage là số bản ghi trong một "gói" (khoảng 53 KB).
// Worker gom bản ghi vào gói trong RAM, đầy gói mới gửi đi một lần,
// thay vì gửi từng bản ghi (sẽ chậm vì phải đồng bộ giữa các goroutine).
const recordsPerPackage = 4096

// rawRecorder là "cuốn sổ" riêng của MỘT worker. Không chia sẻ với ai,
// nên không cần khoá (mutex).
type rawRecorder struct {
	buf []byte        // gói đang ghi dở
	out chan<- []byte // hàng đợi tới writer goroutine
}

func newRawRecorder(out chan<- []byte) *rawRecorder {
	return &rawRecorder{buf: make([]byte, 0, recordsPerPackage*recordSize), out: out}
}

// add ghi một request vào gói. Gói đầy thì gửi đi và lấy gói mới.
func (r *rawRecorder) add(offset, latency time.Duration, kind byte) {
	// Đổi ns sang đơn vị 100 ns, làm tròn tới số gần nhất (+50 rồi chia 100).
	// Phòng trường hợp cực hiếm vượt quá 4 byte: ghi số lớn nhất.
	units := (latency + latencyUnit/2) / latencyUnit
	lat := uint32(math.MaxUint32)
	if units < math.MaxUint32 {
		lat = uint32(units)
	}
	r.buf = binary.LittleEndian.AppendUint64(r.buf, uint64(offset))
	r.buf = binary.LittleEndian.AppendUint32(r.buf, lat)
	r.buf = append(r.buf, kind)

	if len(r.buf) == cap(r.buf) {
		r.out <- r.buf
		r.buf = make([]byte, 0, recordsPerPackage*recordSize)
	}
}

// flush gửi nốt gói cuối (chưa đầy) khi worker dừng.
func (r *rawRecorder) flush() {
	if len(r.buf) > 0 {
		r.out <- r.buf
		r.buf = nil
	}
}

// rawWriter chạy trong MỘT goroutine riêng: nhận gói từ hàng đợi và ghi
// xuống file. Nhờ vậy worker không bao giờ phải tự ghi đĩa (chậm).
// Nó chạy tới khi hàng đợi bị đóng (close) và đã ghi hết các gói còn lại.
func rawWriter(w io.Writer, in <-chan []byte) error {
	bw := bufio.NewWriterSize(w, 1<<20) // bộ đệm 1 MB, ghi đĩa theo khối lớn
	var firstErr error
	for pkg := range in {
		// Gặp lỗi thì vẫn tiếp tục nhận gói (bỏ đi), để worker không bị kẹt.
		if firstErr == nil {
			_, firstErr = bw.Write(pkg)
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return bw.Flush()
}

// rawKind đổi (GET hay SET, có lỗi không, có miss không) thành một byte kind.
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
