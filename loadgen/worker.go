package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// runWorkers chạy cfg.Concurrency worker song song, rồi trả về kết quả tổng.
//
// Dòng thời gian của một lần chạy:
//
//	|---- warmup ----|---------------- duration ----------------|
//	start        measureStart                                 stop
//	   tải đã chạy,       tải vẫn y như vậy, và BÂY GIỜ
//	   nhưng KHÔNG tính   mới tính vào kết quả
//
// Tải chạy liên tục, không dừng giữa warmup và phần đo, để Redis không
// "nghỉ" ở ranh giới.
//
// Sau mỗi request, worker ghi vào 2 chỗ:
//   - bảng đếm của mình (liveCounts, stats.go): collector mỗi giây lấy số ra,
//     ghi một dòng CSV vào perSecond để xem nhanh;
//   - cuốn sổ thô của mình (rawRecorder, raw.go), nếu raw khác nil: ghi đủ
//     từng request. Sổ đầy thì vào hàng đợi (channel), một writer goroutine ghi xuống file .bin.
//
// Nếu info khác nil, một goroutine nữa (sampleRedis, redis_info.go) hỏi Redis
// bằng INFO mỗi giây và ghi vào info, dùng cùng mốc start/measureStart với CSV theo giây.
func runWorkers(ctx context.Context, rdb, infoRdb *redis.Client, cfg Config, perSecond, raw, info io.Writer) (*Result, error) {
	start := time.Now()
	measureStart := start.Add(cfg.Warmup)

	// stopCtx tự "hết hạn" sau warmup + duration. Worker kiểm tra nó TRƯỚC mỗi lệnh.
	// Lệnh thì dùng ctx gốc, để lệnh đang chạy dở lúc hết giờ vẫn hoàn thành
	// bình thường, thay vì bị huỷ giữa chừng và bị tính nhầm là lỗi.
	stopCtx, cancel := context.WithTimeout(ctx, cfg.Warmup+cfg.Duration)
	defer cancel()

	value := randomValue(cfg.ValueSize) // chỉ đọc, nên dùng chung an toàn

	// Mỗi worker một bảng đếm riêng.
	lives := make([]*liveCounts, cfg.Concurrency)
	for i := range lives {
		lives[i] = new(liveCounts)
	}

	// Khởi động collector trước, để nó bắt đầu đếm giây cùng lúc với worker.
	// done là một channel dùng làm "tín hiệu": đóng nó lại nghĩa là "worker đã dừng hết".
	// resultCh là channel để collector gửi kết quả tổng (hoặc lỗi) về khi kết thúc.
	type collectorOutput struct {
		res *Result
		err error
	}
	done := make(chan struct{})
	resultCh := make(chan collectorOutput, 1)
	go func() {
		res, err := collector(perSecond, lives, start, measureStart, done)
		resultCh <- collectorOutput{res, err}
	}()

	// Sampler Redis INFO (nếu bật). Nó dừng khi done bị đóng, giống collector.
	infoErrCh := make(chan error, 1)
	if info != nil {
		go func() { infoErrCh <- sampleRedis(info, infoRdb, start, measureStart, done) }()
	}

	// Hàng đợi gói thô. Sức chứa 256 gói (~13 MB) để worker gần như không
	// bao giờ phải chờ, kể cả khi ổ đĩa thỉnh thoảng chậm một chút.
	var rawQueue chan []byte
	rawErrCh := make(chan error, 1)
	if raw != nil {
		rawQueue = make(chan []byte, 256)
		go func() { rawErrCh <- rawWriter(raw, rawQueue) }()
	}

	var wg sync.WaitGroup
	for _, live := range lives {
		var rec *rawRecorder // nil = không ghi file thô
		if rawQueue != nil {
			rec = newRawRecorder(rawQueue)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(ctx, stopCtx, rdb, cfg, value, measureStart, live, rec)
		}()
	}
	wg.Wait() // chờ tất cả worker dừng hẳn (mỗi worker đã gửi nốt gói cuối)

	close(done)       // báo cho collector: worker đã dừng hết
	out := <-resultCh // chờ collector xử lý giây cuối và gửi kết quả tổng về

	if info != nil {
		if err := <-infoErrCh; err != nil && out.err == nil {
			out.err = fmt.Errorf("sample redis info: %w", err)
		}
	}

	if rawQueue != nil {
		close(rawQueue) // không còn gói nào nữa
		if err := <-rawErrCh; err != nil && out.err == nil {
			out.err = fmt.Errorf("write raw file: %w", err)
		}
	}
	return out.res, out.err
}

// worker là một client closed-loop: gửi một lệnh, chờ trả lời, gửi lệnh tiếp,
// cho tới khi stopCtx hết hạn. Sau mỗi lệnh, nó cộng vào bảng đếm (live),
// và nếu rec khác nil thì ghi thêm request đó vào file thô.
// Warmup hay không là việc của collector (và của phân tích sau, nhờ offset âm).
func worker(ctx, stopCtx context.Context, rdb *redis.Client, cfg Config, value []byte,
	measureStart time.Time, live *liveCounts, rec *rawRecorder) {
	for stopCtx.Err() == nil {
		key := keyName(rand.IntN(cfg.Keyspace)) // chọn key ngẫu nhiên đều (uniform)
		isGet := rand.Float64() < cfg.ReadRatio // tung đồng xu theo read-ratio

		start := time.Now()
		var err error
		if isGet {
			err = rdb.Get(ctx, key).Err()
		} else {
			err = rdb.Set(ctx, key, value, 0).Err()
		}
		latency := time.Since(start)

		live.record(isGet, latency, err)
		if rec != nil {
			miss := errors.Is(err, redis.Nil)
			if miss {
				err = nil // miss không phải lỗi
			}
			rec.add(start.Sub(measureStart), latency, rawKind(isGet, miss, err))
		}
	}
	if rec != nil {
		rec.flush()
	}
}
