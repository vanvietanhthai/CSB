package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// File này đo chính Redis (SUT) mỗi giây, bằng lệnh INFO.
// Mục đích: khi thấy latency tăng ở một giây nào đó, ta xem được ở cùng giây đó
// Redis đang bận gì (CPU, bộ nhớ, viết lại file AOF, fsync bị chậm...).
//
// Sampler dùng MỘT kết nối riêng (không lấy kết nối của worker),
// và chỉ gửi 1 lệnh INFO mỗi giây, so với ~100.000 lệnh/giây của worker,
// nên tải thêm lên Redis là không đáng kể. Có thể tắt bằng -sample-redis=false
// để so sánh.

// infoHeader là dòng tiêu đề của file <prefix>_redis_info.csv.
var infoHeader = []string{
	"t_s",               // thời điểm lấy mẫu, tính từ lúc bắt đầu chạy tải (giống CSV theo giây)
	"phase",             // "warmup" hoặc "measure"
	"redis_cpu_pct",     // % CPU Redis dùng trong giây vừa qua (100 = một lõi CPU chạy hết công suất)
	"used_memory_mb",    // bộ nhớ Redis đang dùng cho dữ liệu
	"redis_cmds_per_s",  // số lệnh Redis xử lý trong giây vừa qua (do Redis tự đếm)
	"aof_size_mb",       // kích thước file AOF hiện tại (0 nếu AOF tắt, tức C1)
	"aof_rewrite",       // 1 = Redis đang viết lại (thu gọn) file AOF
	"aof_delayed_fsync", // tổng số lần fsync bị trễ (chỉ có ý nghĩa với everysec, C3)
}

// newInfoClient tạo kết nối riêng cho sampler: chỉ 1 kết nối là đủ.
func newInfoClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:        cfg.Addr,
		PoolSize:    1,
		DialTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
}

// parseInfo đổi chữ mà INFO trả về thành một map.
// INFO trả về các dòng dạng "used_memory:1234567", và các dòng tiêu đề "# Memory".
func parseInfo(text string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line) // bỏ "\r" ở cuối dòng
		key, val, ok := strings.Cut(line, ":")
		if ok && !strings.HasPrefix(line, "#") {
			m[key] = val
		}
	}
	return m
}

// num đọc một trường số. Trường không có (ví dụ aof_current_size khi AOF tắt) thì là 0.
func num(m map[string]string, key string) float64 {
	v, err := strconv.ParseFloat(m[key], 64)
	if err != nil {
		return 0
	}
	return v
}

// sampleRedis chạy trong một goroutine riêng. Mỗi giây nó gửi INFO,
// so sánh với lần trước, và ghi một dòng CSV. Nó dừng khi channel done bị đóng.
//
// Hai cột được tính bằng "hiệu" giữa hai lần đo liên tiếp:
//   - CPU: Redis báo tổng số giây CPU đã dùng từ lúc khởi động
//     (used_cpu_sys + used_cpu_user). Lấy hiệu chia cho thời gian giữa 2 lần đo → % CPU.
//   - Số lệnh: Redis báo tổng số lệnh từ lúc khởi động (total_commands_processed).
//     Lấy hiệu chia thời gian → số lệnh mỗi giây.
func sampleRedis(out io.Writer, rdb *redis.Client, start, measureStart time.Time, done <-chan struct{}) error {
	w := csv.NewWriter(out)
	if err := w.Write(infoHeader); err != nil {
		return err
	}

	// read gửi INFO, chờ tối đa 2 giây.
	read := func() (map[string]string, time.Time, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		text, err := rdb.Info(ctx, "cpu", "memory", "persistence", "stats").Result()
		return parseInfo(text), time.Now(), err
	}

	// Lần đo đầu tiên chỉ làm "mốc" để tính hiệu, không ghi ra file.
	prev, prevTime, err := read()
	if err != nil {
		return fmt.Errorf("INFO: %w", err)
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return nil
		case <-ticker.C:
		}

		cur, now, err := read()
		if err != nil {
			// Một lần INFO lỗi thì bỏ qua giây đó, không dừng cả lần chạy.
			fmt.Println("warning: INFO failed:", err)
			continue
		}

		secs := now.Sub(prevTime).Seconds()
		cpu := (num(cur, "used_cpu_sys") + num(cur, "used_cpu_user")) -
			(num(prev, "used_cpu_sys") + num(prev, "used_cpu_user"))
		cmds := num(cur, "total_commands_processed") - num(prev, "total_commands_processed")

		// Giống CSV theo giây: một dòng mô tả khoảng [prevTime, now].
		// Khoảng đó BẮT ĐẦU trước measureStart thì thuộc warmup.
		phase := "measure"
		if prevTime.Before(measureStart) {
			phase = "warmup"
		}
		const mb = 1024 * 1024
		row := []string{
			strconv.FormatFloat(now.Sub(start).Seconds(), 'f', 3, 64),
			phase,
			strconv.FormatFloat(cpu/secs*100, 'f', 1, 64),
			strconv.FormatFloat(num(cur, "used_memory")/mb, 'f', 1, 64),
			strconv.FormatFloat(cmds/secs, 'f', 0, 64),
			strconv.FormatFloat(num(cur, "aof_current_size")/mb, 'f', 1, 64),
			strconv.FormatFloat(num(cur, "aof_rewrite_in_progress"), 'f', 0, 64),
			strconv.FormatFloat(num(cur, "aof_delayed_fsync"), 'f', 0, 64),
		}
		if err := w.Write(row); err != nil {
			return err
		}
		w.Flush() // ghi ngay, giống CSV theo giây
		if err := w.Error(); err != nil {
			return err
		}
		prev, prevTime = cur, now
	}
}
