package main

import "testing"

// TestParseInfo kiểm tra parseInfo đọc đúng các dòng "key:value" và bỏ qua dòng tiêu đề.
func TestParseInfo(t *testing.T) {
	text := "# CPU\r\nused_cpu_sys:1.50\r\nused_cpu_user:2.25\r\n\r\n# Memory\r\nused_memory:1048576\r\n"
	m := parseInfo(text)
	if num(m, "used_cpu_sys")+num(m, "used_cpu_user") != 3.75 {
		t.Errorf("cpu = %v", m)
	}
	if num(m, "used_memory") != 1048576 {
		t.Errorf("used_memory = %q", m["used_memory"])
	}
	if num(m, "aof_current_size") != 0 { // không có trường này → 0
		t.Errorf("missing field should be 0")
	}
	if _, ok := m["# CPU"]; ok {
		t.Errorf("header line should be skipped")
	}
}
