// Run from the TiLake module: go run ./tests/iceberg/reader_budget/metrics.go slow.log
// Extract numeric scan metrics only; never emit SQL, config or credentials.
package main

import (
	"bufio"
	"encoding/base64"
	"fmt"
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
	keys := []string{"readers", "initial_readers", "peak_arrow_bytes", "data_read_bytes", "data_files_opened", "peak_prefetch_estimated_bytes"}
	patterns := make([]*regexp.Regexp, len(keys))
	for i, k := range keys {
		patterns[i] = regexp.MustCompile(`\b` + k + `: ([0-9]+)`)
	}
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<20)
	var latency string
	fmt.Println("sql_s," + strings.Join(keys, ","))
	for s.Scan() {
		line := s.Text()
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
		fields := []string{latency}
		for _, p := range patterns {
			field := ""
			if match := p.FindSubmatch(plan); match != nil {
				field = string(match[1])
			}
			fields = append(fields, field)
		}
		fmt.Println(strings.Join(fields, ","))
	}
	if err := s.Err(); err != nil {
		panic(err)
	}
}
