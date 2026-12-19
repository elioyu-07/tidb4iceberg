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
	"encoding/binary"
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
				lateRead: &lateStringRead{key: iceberg.NestedField{ID: 3, Name: "key"}, text: iceberg.NestedField{ID: 7, Name: "text"}, keyPos: 0, batch: 512, matches: func(v int64) bool { return v < 1000 }, mayMatch: func(lo, hi int64) bool { return lo < 1000 }}}
			opened, err := p.read(stats, false, nil, true)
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
			require.EqualValues(t, 4, stats.Layers().LateKeyPages)
			require.Positive(t, stats.Layers().LateSkipped)
			require.Zero(t, stats.Layers().LateFallback)
			require.Equal(t, adaptive, stats.AdaptivePrefetch)
		})
	}
}

// Key/text pages deliberately have different row boundaries. Exercise real V1
// and V2 page decoders, signed extremes and the original full-key fallback.
func TestIcebergLateKeyPages(t *testing.T) {
	for _, tc := range []struct {
		name       string
		version    parquet.DataPageVersion
		keyIndex   bool
		dictionary bool
	}{
		{"v1", parquet.DataPageV1, true, false}, {"v2", parquet.DataPageV2, true, false},
		{"missing-key-index", parquet.DataPageV1, false, false}, {"dictionary", parquet.DataPageV1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 65536
			root := &url.URL{Scheme: "file", Path: t.TempDir()}
			path := filepath.Join(root.Path, "keys.parquet")
			f, err := os.Create(path)
			require.NoError(t, err)
			text, err := schema.NewPrimitiveNodeLogical("t", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 7)
			require.NoError(t, err)
			group, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{schema.NewInt64Node("k", parquet.Repetitions.Required, 3), text}, -1)
			require.NoError(t, err)
			props := parquet.NewWriterProperties(parquet.WithDataPageVersion(tc.version), parquet.WithPageIndexEnabled(true), parquet.WithPageIndexEnabledFor("k", tc.keyIndex), parquet.WithDictionaryDefault(false), parquet.WithDictionaryFor("k", tc.dictionary), parquet.WithDictionaryCostFallbackFor("k", false), parquet.WithDataPageSize(32768))
			w := file.NewParquetWriter(f, group, file.WithWriterProps(props))
			rg := w.AppendRowGroup()
			ids := make([]int64, n)
			defs := make([]int16, n)
			var texts []parquet.ByteArray
			for i := range n {
				ids[i] = int64(i - n/2)
				if i%7 != 0 {
					defs[i] = 1
					texts = append(texts, []byte(fmt.Sprintf("%064d", i)))
				}
			}
			ids[0], ids[n-1] = -1<<63, 1<<63-1
			col, err := rg.NextColumn()
			require.NoError(t, err)
			_, err = col.(*file.Int64ColumnChunkWriter).WriteBatch(ids, nil, nil)
			require.NoError(t, err)
			col, err = rg.NextColumn()
			require.NoError(t, err)
			_, err = col.(*file.ByteArrayColumnChunkWriter).WriteBatch(texts, defs, nil)
			require.NoError(t, err)
			require.NoError(t, rg.Close())
			require.NoError(t, w.Close())
			info, err := os.Stat(path)
			require.NoError(t, err)
			d, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file://"+path, iceberg.ParquetFile, nil, nil, nil, n, info.Size())
			require.NoError(t, err)
			out := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int64}, {Name: "t", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
			for _, comparison := range []struct {
				name  string
				match func(int64) bool
			}{
				{"lt", func(v int64) bool { return v < -30000 }}, {"le", func(v int64) bool { return v <= -30000 }},
				{"gt", func(v int64) bool { return v > 30000 }}, {"ge", func(v int64) bool { return v >= 30000 }},
				{"min", func(v int64) bool { return v <= -1<<63 }}, {"max", func(v int64) bool { return v >= 1<<63-1 }},
				{"empty", func(v int64) bool { return v < -1<<63 }},
			} {
				t.Run(comparison.name, func(t *testing.T) {
					stats := &ScanStats{}
					fs := &rootedIcebergIO{root: root, open: func(name string) (icebergio.File, error) { return os.Open(name) }, stats: stats}
					p := lateStringRead{key: iceberg.NestedField{ID: 3, Name: "k"}, text: iceberg.NestedField{ID: 7, Name: "t"}, matches: comparison.match}
					p.mayMatch = func(lo, hi int64) bool { return p.matches(lo) || p.matches(hi) }
					rec, err := p.read(t.Context(), fs, out, d.Build())
					require.NoError(t, err)
					require.NotNil(t, rec)
					defer rec.Release()
					keys, values := rec.Column(0).(*array.Int64), rec.Column(1).(*array.String)
					j := 0
					for i, id := range ids {
						if !p.matches(id) {
							continue
						}
						require.Less(t, j, keys.Len())
						require.Equal(t, id, keys.Value(j))
						require.Equal(t, i%7 == 0, values.IsNull(j))
						if !values.IsNull(j) {
							require.Equal(t, fmt.Sprintf("%064d", i), values.Value(j))
						}
						j++
					}
					require.Equal(t, j, keys.Len())
					if tc.keyIndex && !tc.dictionary {
						require.Positive(t, stats.Layers().LateKeyIndexBytes)
						require.Greater(t, stats.Layers().LateKeyPagesTotal, stats.Layers().LateKeyPages)
					} else {
						require.Zero(t, stats.Layers().LateKeyIndexBytes)
					}
				})
			}
			// An index read failure must propagate, not silently turn into a full read.
			if tc.keyIndex && !tc.dictionary {
				in, err := os.Open(path)
				require.NoError(t, err)
				defer in.Close()
				r, err := file.NewParquetReader(in)
				require.NoError(t, err)
				defer r.Close()
				key, err := r.RowGroup(0).MetaData().ColumnChunk(0)
				require.NoError(t, err)
				p := lateStringRead{mayMatch: func(lo, hi int64) bool { return lo < 0 }}
				_, _, _, _, err = p.readKeyPages(t.Context(), lateKeyReadError{}, r, 0, key, n, info.Size(), nil)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				_, _, _, _, err = p.readKeyPages(ctx, in, r, 0, key, n, info.Size(), nil)
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

// A valid index may identify three sparse candidates whose enclosing key
// window is too expensive. Keep index counts, and count the full successful
// key read, even when the text still takes its page fast path.
func TestIcebergLateKeyCostFallbackStats(t *testing.T) {
	const n = 90000
	for _, withIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("index=%v", withIndex), func(t *testing.T) {
			root := &url.URL{Scheme: "file", Path: t.TempDir()}
			path := filepath.Join(root.Path, "widekey.parquet")
			f, err := os.Create(path)
			require.NoError(t, err)
			text, err := schema.NewPrimitiveNodeLogical("t", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 7)
			require.NoError(t, err)
			group, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{schema.NewInt64Node("k", parquet.Repetitions.Required, 3), text}, -1)
			require.NoError(t, err)
			props := parquet.NewWriterProperties(parquet.WithDataPageVersion(parquet.DataPageV2), parquet.WithPageIndexEnabled(true), parquet.WithPageIndexEnabledFor("k", withIndex), parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(25000), parquet.WithBatchSize(197))
			w := file.NewParquetWriter(f, group, file.WithWriterProps(props))
			rg := w.AppendRowGroup()
			ids := make([]int64, n)
			defs := make([]int16, n)
			var texts []parquet.ByteArray
			for i := range n {
				ids[i] = int64(i + 1)
				if i%3 != 0 {
					defs[i] = 1
					texts = append(texts, []byte(fmt.Sprintf("%064d", i)))
				}
			}
			for _, i := range []int{22900, 45060, 66300} {
				ids[i] = -int64(i)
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
			require.NoError(t, w.Close())
			info, err := os.Stat(path)
			require.NoError(t, err)
			data, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "file://"+path, iceberg.ParquetFile, nil, nil, nil, n, info.Size())
			require.NoError(t, err)
			out := arrow.NewSchema([]arrow.Field{{Name: "t", Type: arrow.BinaryTypes.String, Nullable: true}, {Name: "k", Type: arrow.PrimitiveTypes.Int64}}, nil)
			for _, empty := range []bool{false, true} {
				stats := &ScanStats{}
				fs := &rootedIcebergIO{root: root, open: func(name string) (icebergio.File, error) { return os.Open(name) }, stats: stats}
				p := lateStringRead{key: iceberg.NestedField{ID: 3, Name: "k"}, text: iceberg.NestedField{ID: 7, Name: "t"}, keyPos: 1, matches: func(v int64) bool { return v < 0 }}
				if empty {
					p.matches = func(v int64) bool { return v < -100000 }
				}
				p.mayMatch = func(lo, hi int64) bool { return p.matches(lo) || p.matches(hi) }
				rec, err := p.read(t.Context(), fs, out, data.Build())
				require.NoError(t, err)
				require.NotNil(t, rec)
				defer rec.Release()
				l := stats.Layers()
				t.Logf("empty=%v stats=%+v", empty, l)
				if withIndex {
					require.EqualValues(t, 29, l.LateKeyPagesTotal)
					require.Positive(t, l.LateKeyIndexBytes)
					if empty {
						require.Zero(t, l.LateKeyCandidates)
						require.Zero(t, l.LateKeyPages)
					} else {
						require.EqualValues(t, 3, l.LateKeyCandidates)
						require.Equal(t, l.LateKeyPagesTotal, l.LateKeyPages)
					}
				} else {
					require.Zero(t, l.LateKeyPagesTotal)
					require.Zero(t, l.LateKeyCandidates)
					require.Zero(t, l.LateKeyPages)
					require.Zero(t, l.LateKeyIndexBytes)
				}
				if empty {
					require.Zero(t, rec.NumRows())
					require.Zero(t, l.LatePages)
					continue
				}
				require.EqualValues(t, 3, rec.NumRows())
				require.Positive(t, l.LatePages) // text page fast path survives key fallback
				require.Positive(t, l.LateSkipped)
				for j, i := range []int{22900, 45060, 66300} {
					require.EqualValues(t, -i, rec.Column(1).(*array.Int64).Value(j))
					values := rec.Column(0).(*array.String)
					require.Equal(t, i%3 == 0, values.IsNull(j))
					if !values.IsNull(j) {
						require.Equal(t, fmt.Sprintf("%064d", i), values.Value(j))
					}
				}
			}
		})
	}
}

type lateKeyReadError struct{}

func (lateKeyReadError) ReadAt([]byte, int64) (int, error) { return 0, io.ErrUnexpectedEOF }

// Index boundary order is not a prerequisite: choose a conservative contiguous
// window even on unsorted pages. Reject ambiguous bounds rather than pruning.
func TestIcebergLateKeyIndexBounds(t *testing.T) {
	encode := func(v int64) []byte { b := make([]byte, 8); binary.LittleEndian.PutUint64(b, uint64(v)); return b }
	idx := &lateKeyTestIndex{nulls: make([]bool, 3), mins: [][]byte{encode(-1 << 63), encode(100), encode(-10)}, maxs: [][]byte{encode(-100), encode(1<<63 - 1), encode(10)}}
	p := lateStringRead{mayMatch: func(lo, hi int64) bool { return lo < 0 }}
	pages := make([]*metadata.PageLocation, 3)
	lo, hi, count, ok := p.keyPageWindow(idx, pages)
	require.True(t, ok)
	require.Equal(t, 0, lo)
	require.Equal(t, 2, hi)
	require.Equal(t, 2, count)
	for _, bad := range []func(*lateKeyTestIndex){
		func(i *lateKeyTestIndex) { i.mins = i.mins[:2] },
		func(i *lateKeyTestIndex) { i.mins = [][]byte{{1}, encode(100), encode(-10)} },
		func(i *lateKeyTestIndex) { i.nulls = []bool{true, false, false} },
		func(i *lateKeyTestIndex) { i.mins = [][]byte{encode(0), encode(100), encode(-10)} },
		func(i *lateKeyTestIndex) { i.counts = []int64{1, 0, 0} },
	} {
		clone := *idx
		bad(&clone)
		_, _, _, ok = p.keyPageWindow(&clone, pages)
		require.False(t, ok)
	}
}

type lateKeyTestIndex struct {
	metadata.ColumnIndex
	nulls      []bool
	mins, maxs [][]byte
	counts     []int64
}

func (i *lateKeyTestIndex) GetNullPages() []bool   { return i.nulls }
func (i *lateKeyTestIndex) GetMinValues() [][]byte { return i.mins }
func (i *lateKeyTestIndex) GetMaxValues() [][]byte { return i.maxs }
func (i *lateKeyTestIndex) IsSetNullCounts() bool  { return i.counts != nil }
func (i *lateKeyTestIndex) GetNullCounts() []int64 { return i.counts }
