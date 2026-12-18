// Extract numeric scan observations from the private slow log.
// Run: go run ./tests/iceberg/sparse_pages/metrics slow.log
// Extract numeric scan metrics only; never emit SQL, config or credentials.
package main

import (
	"bufio"
	"encoding/base64"
	"encoding/csv"
	"os"
	"regexp"
	"strings"

	"github.com/golang/snappy"
)

func main() {
	f, err := os.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	defer f.Close()
	keys := []string{"readers", "opens", "read_bytes", "peak_arrow_bytes", "data_read_bytes", "data_files_opened", "late_key_total", "late_key_candidates", "late_key_pages", "late_key_index_bytes", "late_string_pages", "late_string_skipped", "late_fallback_files", "late_text_candidates", "late_text_ranges", "late_text_range_fallback", "late_text_cost_fallback"}
	patterns := make([]*regexp.Regexp, len(keys))
	for i, k := range keys {
		patterns[i] = regexp.MustCompile(`\b` + k + `: ([0-9]+)`)
	}
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<20)
	var latency, timestamp string
	writer := csv.NewWriter(os.Stdout)
	defer writer.Flush()
	_ = writer.Write(append([]string{"time", "sql_s"}, keys...))
	for s.Scan() {
		line := s.Text()
		if strings.HasPrefix(line, "# Time: ") {
			timestamp = strings.TrimPrefix(line, "# Time: ")
		}
		if strings.HasPrefix(line, "# Query_time: ") {
			latency = strings.Fields(line)[2]
		}
		if !strings.HasPrefix(line, "# Plan: tidb_decode_plan('") {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(strings.Split(line, "'")[1])
		if err != nil {
			panic(err)
		}
		plan, err := snappy.Decode(nil, raw)
		if err != nil {
			panic(err)
		}
		if !strings.Contains(string(plan), "iceberg: {") {
			continue
		}
		fields := []string{timestamp, latency}
		for _, p := range patterns {
			field := ""
			if match := p.FindSubmatch(plan); match != nil {
				field = string(match[1])
			}
			fields = append(fields, field)
		}
		_ = writer.Write(fields)
	}
	if err := s.Err(); err != nil {
		panic(err)
	}
}
