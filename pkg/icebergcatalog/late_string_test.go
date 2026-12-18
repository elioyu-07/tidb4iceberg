// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package icebergcatalog

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestIcebergLateStringRead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version parquet.DataPageVersion
		index   bool
	}{
		{"v1", parquet.DataPageV1, true}, {"v2", parquet.DataPageV2, true}, {"no-index", parquet.DataPageV1, false},
	} {
		t.Run(tc.name, func(t *testing.T) { testLateStringFile(t, tc.version, tc.index) })
	}
}

func testLateStringFile(t *testing.T, version parquet.DataPageVersion, index bool) {
	const n = 32768
	root := &url.URL{Scheme: "file", Path: t.TempDir()}
	path := filepath.Join(root.Path, "test.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	text, err := schema.NewPrimitiveNodeLogical("old_text", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 7)
	require.NoError(t, err)
	group, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{schema.NewInt64Node("old_key", parquet.Repetitions.Required, 3), text}, -1)
	require.NoError(t, err)
	props := parquet.NewWriterProperties(parquet.WithDataPageVersion(version), parquet.WithDictionaryDefault(false), parquet.WithPageIndexEnabled(index), parquet.WithDataPageSize(65536))
	writer := file.NewParquetWriter(f, group, file.WithWriterProps(props))
	rg := writer.AppendRowGroup()
	ids := make([]int64, n)
	defs := make([]int16, n)
	var texts []parquet.ByteArray
	for i := range n {
		ids[i] = int64(i)
		if i%5 != 0 {
			defs[i] = 1
			texts = append(texts, []byte(fmt.Sprintf("%064d", i)))
		}
	}
	col, err := rg.NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.Int64ColumnChunkWriter).WriteBatch(ids, nil, nil)
	require.NoError(t, err)
	col, err = rg.NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.ByteArrayColumnChunkWriter).WriteBatch(texts, defs, nil)
	require.NoError(t, err)
	require.NoError(t, rg.Close())
	require.NoError(t, writer.Close())
	info, err := os.Stat(path)
	require.NoError(t, err)
	data, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file://"+path, iceberg.ParquetFile, nil, nil, nil, n, info.Size())
	require.NoError(t, err)
	fs := &rootedIcebergIO{root: root, open: func(name string) (icebergio.File, error) { return os.Open(name) }, stats: &ScanStats{}}
	if index && version == parquet.DataPageV1 {
		testLateStringReaderAdmission(t, root, path, n, info.Size())
	}
	out := arrow.NewSchema([]arrow.Field{{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true}, {Name: "key", Type: arrow.PrimitiveTypes.Int64}}, nil)
	p := lateStringRead{key: iceberg.NestedField{ID: 3, Name: "key", Required: true}, text: iceberg.NestedField{ID: 7, Name: "text"}, keyPos: 1, batch: 512}
	for _, start := range []int64{0, n - 4033} {
		p.matches = func(id int64) bool { return id >= start && id < start+4033 }
		rec, err := p.read(t.Context(), fs, out, data.Build())
		require.NoError(t, err)
		if !index {
			require.Nil(t, rec)
			return
		}
		require.NotNil(t, rec)
		require.EqualValues(t, 4033, rec.NumRows())
		keys := rec.Column(1).(*array.Int64)
		values := rec.Column(0).(*array.String)
		for i := range keys.Len() {
			id := start + int64(i)
			require.Equal(t, id, keys.Value(i))
			require.Equal(t, id%5 == 0, values.IsNull(i))
			if !values.IsNull(i) {
				require.Equal(t, fmt.Sprintf("%064d", id), values.Value(i))
			}
		}
		rec.Release()
	}
	require.Positive(t, fs.stats.Layers().LateSkipped)
	// The caller may stop in the middle of a page (LIMIT). Slices retain
	// their buffers and the underlying record must be released on early exit.
	stream, err := p.open(t.Context(), fs, nil, out, []table.FileScanTask{{File: data.Build()}})
	require.NoError(t, err)
	var first arrow.RecordBatch
	for batch, err := range stream {
		require.NoError(t, err)
		first = batch
		break
	}
	require.NotNil(t, first)
	require.EqualValues(t, 512, first.NumRows())
	require.EqualValues(t, n-4033, first.Column(1).(*array.Int64).Value(0))
	first.Release()
	p.matches = func(int64) bool { return false }
	rec, err := p.read(t.Context(), fs, out, data.Build())
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Zero(t, rec.NumRows())
	rec.Release()
	p.matches = func(id int64) bool { return id%4096 == 0 }
	rec, err = p.read(t.Context(), fs, out, data.Build())
	require.NoError(t, err)
	require.Nil(t, rec)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = p.read(ctx, fs, out, data.Build())
	require.ErrorIs(t, err, context.Canceled)
	p.text.ID = 8
	rec, err = p.read(t.Context(), fs, out, data.Build())
	require.NoError(t, err)
	require.Nil(t, rec)
}

func TestIcebergLateStringPlan(t *testing.T) {
	// The Iceberg schema can be nullable even when the physical key is required.
	s := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.Int64Type{}}, iceberg.NestedField{ID: 2, Name: "txt", Type: iceberg.StringType{}})
	meta, err := table.NewMetadata(s, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "file:///data", iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	tbl := table.New([]string{"db", "t"}, meta, "file:///data/meta.json", nil, nil)
	scan := tbl.Scan(table.WithSelectedFields("k", "txt"))
	defer scan.Close()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file:///data/f.parquet", iceberg.ParquetFile, nil, nil, nil, 2000, 4<<20)
	require.NoError(t, err)
	lo, err := iceberg.NewLiteral(int64(-1000)).MarshalBinary()
	require.NoError(t, err)
	hi, err := iceberg.NewLiteral(int64(999)).MarshalBinary()
	require.NoError(t, err)
	f := b.LowerBoundValues(map[int][]byte{1: lo}).UpperBoundValues(map[int][]byte{1: hi}).Build()
	task := table.FileScanTask{File: f, Length: f.FileSizeBytes()}
	ref := iceberg.Reference("k")
	for _, tc := range []struct {
		expr      iceberg.BooleanExpression
		boundary  int64
		inclusive bool
	}{
		{iceberg.LessThan(ref, int64(-950)), -950, false}, {iceberg.LessThanEqual(ref, int64(-950)), -950, true},
		{iceberg.GreaterThan(ref, int64(950)), 950, false}, {iceberg.GreaterThanEqual(ref, int64(950)), 950, true},
	} {
		p := planLateStringRead(scan, tc.expr, []table.FileScanTask{task}, 128)
		require.NotNil(t, p)
		require.Equal(t, tc.inclusive, p.matches(tc.boundary))
	}
	filter := iceberg.LessThan(ref, int64(-950))
	require.Nil(t, planLateStringRead(scan, iceberg.LessThan(ref, int64(990)), []table.FileScanTask{task}, 128))
	for _, change := range []func(*table.FileScanTask){
		func(t *table.FileScanTask) { t.Start = 1 }, func(t *table.FileScanTask) { t.Length-- },
		func(t *table.FileScanTask) { t.Residual = iceberg.GreaterThan(ref, int64(0)) },
		func(t *table.FileScanTask) { t.DeleteFiles = []iceberg.DataFile{f} }, func(t *table.FileScanTask) { t.EqualityDeleteFiles = []iceberg.DataFile{f} },
	} {
		bad := task
		change(&bad)
		require.Nil(t, planLateStringRead(scan, filter, []table.FileScanTask{task, bad}, 128))
	}
}

func TestIcebergLateStringDensity(t *testing.T) {
	p := lateStringRead{matches: func(x int64) bool { return x < 400000 }}
	require.True(t, p.tooDense(0, 1249996, 312500))
	p.matches = func(x int64) bool { return x < 20000 }
	require.False(t, p.tooDense(0, 1249996, 312500))
	p.matches = func(x int64) bool { return x <= -1 }
	require.True(t, p.tooDense(-1<<63, 1<<63-1, 1024))
	p.matches = func(x int64) bool { return x > 1<<62 }
	require.False(t, p.tooDense(-1<<63, 1<<63-1, 1024))
}

func TestIcebergLateStringPageBounds(t *testing.T) {
	pages := []*metadata.PageLocation{{Offset: 4, CompressedPageSize: 20}, {Offset: 24, CompressedPageSize: 30, FirstRowIndex: 9}}
	require.True(t, validStringPages(pages, 10, 4, 50, 60))
	require.False(t, validStringPages(pages, 10, 4, 50, 53))
	require.False(t, validStringPages(pages, 9, 4, 50, 60))
	pages[1].Offset--
	require.False(t, validStringPages(pages, 10, 4, 50, 60))
	pages[1] = nil
	require.False(t, validStringPages(pages, 10, 4, 50, 60))
}

// Exercise the actual plannedScan dispatch, not just lateStringRead.open.
// Four unique tasks must use page reads both with ordinary admission and leases.
func testLateStringReaderAdmission(t *testing.T, root *url.URL, source string, rows, size int64) {
	defer config.RestoreFunc()()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 3, Name: "key", Type: iceberg.Int64Type{}}, iceberg.NestedField{ID: 7, Name: "text", Type: iceberg.StringType{}})
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, root.String(), iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	var tasks []table.FileScanTask
	for i := range 4 {
		path := filepath.Join(root.Path, fmt.Sprintf("task%d.parquet", i))
		require.NoError(t, os.Link(source, path))
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file://"+path, iceberg.ParquetFile, nil, nil, nil, rows, size)
		require.NoError(t, err)
		tasks = append(tasks, table.FileScanTask{File: b.Build(), Length: size})
	}
	for _, adaptive := range []bool{false, true} {
		t.Run(fmt.Sprintf("dispatch-adaptive-%v", adaptive), func(t *testing.T) {
			config.UpdateGlobal(func(c *config.Config) { c.Iceberg.AdaptivePrefetch = adaptive; c.Iceberg.ReadConcurrency = 2 })
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			stats := &ScanStats{}
			fs := &rootedIcebergIO{root: root, open: func(name string) (icebergio.File, error) { return os.Open(name) }, stats: stats}
			tbl := table.New([]string{"db", "t"}, meta, root.String()+"/metadata.json", func(context.Context) (icebergio.IO, error) { return fs, nil }, nil)
			options := []table.ScanOption{table.WithSelectedFields("key", "text")}
			p := plannedScan{ctx: ctx, cancel: cancel, fsys: fs, pinned: tbl, scan: tbl.Scan(options...), options: options, closer: io.NopCloser(strings.NewReader("")), tasks: tasks, batchSize: 512,
				lateRead: &lateStringRead{key: iceberg.NestedField{ID: 3, Name: "key"}, text: iceberg.NestedField{ID: 7, Name: "text"}, keyPos: 0, batch: 512, matches: func(v int64) bool { return v < 1000 }}}
			opened, err := p.read(stats, false, true)
			require.NoError(t, err)
			defer opened.Close()
			var got int64
			for r, err := range opened.Records {
				require.NoError(t, err)
				keys := r.Column(0).(*array.Int64)
				for i := range keys.Len() {
					require.Less(t, keys.Value(i), int64(1000))
				}
				got += r.NumRows()
				r.Release()
			}
			require.EqualValues(t, 4000, got)
			require.Positive(t, stats.Layers().LatePages)
			require.Positive(t, stats.Layers().LateSkipped)
			require.Zero(t, stats.Layers().LateFallback)
			require.Equal(t, adaptive, stats.AdaptivePrefetch)
		})
	}
}
