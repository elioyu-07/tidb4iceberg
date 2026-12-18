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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// Restrict late reads to a single flat, unsplit row group. These caps also
// bound the per-reader scratch space before we hand off the first batch.
const (
	lateMaxRows     = 1 << 19
	lateMaxRange    = 4 << 20
	lateMaxSelected = 1 << 16
)

type lateStringRead struct {
	key, text iceberg.NestedField
	keyPos    int
	batch     int64
	matches   func(int64) bool
	// Set only for the four signed monotone comparisons planned below.
	mayMatch func(int64, int64) bool
}

func planLateStringRead(scan *table.Scan, filter iceberg.BooleanExpression, tasks []table.FileScanTask, batch int) *lateStringRead {
	pred, ok := filter.(iceberg.UnboundPredicate)
	if !ok || len(tasks) == 0 || batch <= 0 {
		return nil
	}
	ref, ok := pred.Term().(iceberg.Reference)
	if !ok {
		return nil
	}
	projection, err := scan.Projection()
	if err != nil || projection.NumFields() != 2 {
		return nil
	}
	keyPos := 0
	if projection.Field(0).Name != string(ref) {
		keyPos = 1
	}
	k, v := projection.Field(keyPos), projection.Field(1-keyPos)
	if k.Name != string(ref) || !k.Type.Equals(iceberg.PrimitiveTypes.Int64) || !v.Type.Equals(iceberg.PrimitiveTypes.String) {
		return nil
	}
	expr, err := pred.Bind(projection, true)
	bound, ok := expr.(iceberg.BoundLiteralPredicate)
	if err != nil || !ok {
		return nil
	}
	limit, ok := bound.Literal().(iceberg.Int64Literal)
	if !ok {
		return nil
	}
	p := &lateStringRead{key: k, text: v, keyPos: keyPos, batch: int64(batch)}
	switch bound.Op() {
	case iceberg.OpLT:
		p.matches = func(x int64) bool { return x < int64(limit) }
	case iceberg.OpLTEQ:
		p.matches = func(x int64) bool { return x <= int64(limit) }
	case iceberg.OpGT:
		p.matches = func(x int64) bool { return x > int64(limit) }
	case iceberg.OpGTEQ:
		p.matches = func(x int64) bool { return x >= int64(limit) }
	default:
		return nil
	}
	p.mayMatch = func(lo, hi int64) bool { return p.matches(lo) || p.matches(hi) }
	for _, t := range tasks {
		if t.Start != 0 || t.Length != t.File.FileSizeBytes() || t.Length < 1<<20 || t.Length > maxPrefetchDataBytes ||
			t.File.Count() <= 0 || t.File.Count() > lateMaxRows || len(t.File.SplitOffsets()) > 1 ||
			len(t.DeleteFiles)+len(t.EqualityDeleteFiles)+len(t.DeletionVectorFiles) != 0 {
			return nil
		}
		if size, known := t.File.ColumnSizes()[v.ID]; known && size < 1<<20 {
			return nil
		}
		// Cost hint only: reject ranges likely to hit either the selected
		// row cap or more than half the file, before opening it. The actual
		// selection is always computed from decoded values, not statistics.
		lo, hasLo := estimateIntegerBound(k.Type, t.File.LowerBoundValues()[k.ID])
		hi, hasHi := estimateIntegerBound(k.Type, t.File.UpperBoundValues()[k.ID])
		if !hasLo || !hasHi || hi <= lo || p.tooDense(lo, hi, t.File.Count()) {
			return nil
		}
		if t.Residual != nil && !t.Residual.Equals(filter) && !t.Residual.Equals(bound) {
			return nil
		}
	}
	return p
}

// Interpolate from the matching end without overflowing on the full INT64
// domain. Both rows and the remainder are bounded by lateMaxRows.
func (p *lateStringRead) tooDense(lo, hi, rows int64) bool {
	span, n := uint64(hi)-uint64(lo), uint64(rows)
	limit := min(n/2, lateMaxSelected)
	delta := int64(span/n*limit + (span%n)*limit/n)
	if p.matches(lo) {
		return p.matches(lo + delta)
	}
	return p.matches(hi - delta)
}

// Either finish a whole file before emitting anything, or delegate its original
// task to iceberg-go. Never retry a failed range read as a new object version.
func (p *lateStringRead) open(ctx context.Context, fs *rootedIcebergIO, scan *table.Scan, out *arrow.Schema, task []table.FileScanTask) (iter.Seq2[arrow.RecordBatch, error], error) {
	rec, err := p.read(ctx, fs, out, task[0].File)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		if fs.stats != nil {
			fs.stats.lateFallback.Add(1)
		}
		_, stream, err := scan.ReadTasks(ctx, task)
		return stream, err
	}
	return func(yield func(arrow.RecordBatch, error) bool) {
		defer rec.Release()
		for start := int64(0); start < rec.NumRows(); start += p.batch {
			if ctx.Err() != nil {
				yield(nil, ctx.Err())
				return
			}
			if !yield(rec.NewSlice(start, min(start+p.batch, rec.NumRows())), nil) {
				return
			}
		}
	}, nil
}

func (p *lateStringRead) read(ctx context.Context, fs *rootedIcebergIO, out *arrow.Schema, data iceberg.DataFile) (batch arrow.RecordBatch, err error) {
	// Arrow's low-level metadata and page decoders can panic on malformed input.
	// This runs in an I/O worker, outside the SQL executor's recovery boundary.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid Parquet late read: %v", r)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if out.NumFields() != 2 || out.Field(p.keyPos).Name != p.key.Name || out.Field(1-p.keyPos).Name != p.text.Name ||
		out.Field(p.keyPos).Type.ID() != arrow.INT64 || out.Field(1-p.keyPos).Type.ID() != arrow.STRING {
		return nil, nil
	}
	input, err := fs.Open(data.FilePath())
	if err != nil {
		return nil, err
	}
	defer input.Close()
	mem := compute.GetAllocator(ctx)
	props := parquet.NewReaderProperties(mem)
	r, err := file.NewParquetReader(input, file.WithReadProps(props))
	if err != nil {
		return nil, err
	}
	return p.readGroup(ctx, input, r, out, data, fs.stats)
}

func (p *lateStringRead) readGroup(ctx context.Context, input io.ReaderAt, r *file.Reader, out *arrow.Schema,
	data iceberg.DataFile, stats *ScanStats,
) (arrow.RecordBatch, error) {
	mem := compute.GetAllocator(ctx)
	n := data.Count()
	if r.MetaData().FileDecryptor != nil || r.NumRowGroups() != 1 || r.NumRows() != n || r.RowGroup(0).NumRows() != n {
		return nil, nil
	}
	s := r.MetaData().Schema
	ki, vi := -1, -1
	for i, col := range s.Columns() {
		if col.MaxRepetitionLevel() != 0 || col.SchemaNode() != s.ColumnRoot(i) || col.SchemaNode().FieldID() <= 0 {
			return nil, nil
		}
		switch int(col.SchemaNode().FieldID()) {
		case p.key.ID:
			// Iceberg can relax a required field to optional. Only use the
			// fast path if the physical key really has no nulls.
			if ki != -1 || col.MaxDefinitionLevel() != 0 || col.PhysicalType() != parquet.Types.Int64 || !col.LogicalType().IsNone() {
				return nil, nil
			}
			ki = i
		case p.text.ID:
			if vi != -1 || col.MaxDefinitionLevel() > 1 || (p.text.Required && col.MaxDefinitionLevel() != 0) ||
				col.PhysicalType() != parquet.Types.ByteArray || !col.LogicalType().Equals(schema.StringLogicalType{}) {
				return nil, nil
			}
			vi = i
		}
	}
	if ki < 0 || vi < 0 {
		return nil, nil
	}
	rg := r.RowGroup(0)
	key, err := rg.MetaData().ColumnChunk(ki)
	if err != nil {
		return nil, err
	}
	text, err := rg.MetaData().ColumnChunk(vi)
	if err != nil {
		return nil, err
	}
	loc := text.GetOffsetIndexLocation()
	if key.CryptoMetadata() != nil || text.CryptoMetadata() != nil || key.FilePath() != "" || text.FilePath() != "" ||
		key.NumValues() != n || text.NumValues() != n || key.TotalCompressedSize() <= 0 || key.TotalCompressedSize() > lateMaxRange ||
		text.HasDictionaryPage() || text.TotalCompressedSize() < 1<<20 || text.TotalUncompressedSize() <= 0 || text.TotalUncompressedSize() > 32<<20 ||
		loc == nil || loc.Length <= 0 || loc.Length > 64<<10 || loc.Offset < 0 || loc.Offset > data.FileSizeBytes()-int64(loc.Length) {
		return nil, nil
	}
	// Do not open the string column: Arrow's default GetStream eagerly reads
	// the whole compressed chunk. Read the bounded OffsetIndex independently.
	index := make([]byte, loc.Length)
	if _, err = input.ReadAt(index, loc.Offset); err != nil {
		return nil, err
	}
	pages := metadata.NewOffsetIndex(index, parquet.NewReaderProperties(mem), nil).GetPageLocations()
	if !validStringPages(pages, n, text.DataPageOffset(), text.TotalCompressedSize(), data.FileSizeBytes()) {
		return nil, nil
	}
	ids, keyStart, used, fullKeyPages, err := p.readKeyPages(ctx, input, r, ki, key, n, data.FileSizeBytes(), stats)
	if err != nil {
		return nil, err
	}
	if !used {
		col, err := rg.Column(ki)
		if err != nil {
			return nil, err
		}
		defer col.Close()
		ids = make([]int64, n)
		levels, count, err := col.(*file.Int64ColumnChunkReader).ReadBatch(n, ids, nil, nil)
		if err != nil {
			return nil, err
		}
		if levels != n || int64(count) != n {
			return nil, io.ErrUnexpectedEOF
		}
		if stats != nil {
			// Only a validated index supplies the count; missing indexes stay unknown.
			stats.lateKeyPages.Add(fullKeyPages)
		}
	}
	return p.readWindow(ctx, input, r, vi, text, pages, ids, keyStart, n, out, stats)
}

func (p *lateStringRead) readWindow(ctx context.Context, input io.ReaderAt, r *file.Reader, vi int,
	text *metadata.ColumnChunkMetaData, pages []*metadata.PageLocation, ids []int64, keyStart, rows int64, out *arrow.Schema, stats *ScanStats,
) (arrow.RecordBatch, error) {
	first, last, selected := rows, int64(-1), 0
	for i, id := range ids {
		if p.matches(id) {
			first = min(first, keyStart+int64(i))
			last = keyStart + int64(i)
			selected++
			if selected > lateMaxSelected {
				return nil, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(compute.GetAllocator(ctx), out)
	defer builder.Release()
	readPages := 0
	if selected > 0 {
		// A single coalesced range keeps remote request count independent of
		// the number of selected pages. Scattered selections use the SDK instead.
		lo, hi := 0, 0
		for i, page := range pages {
			if page.FirstRowIndex <= int64(first) {
				lo = i
			}
			if page.FirstRowIndex <= int64(last) {
				hi = i
			}
		}
		start := pages[lo].Offset
		size := pages[hi].Offset + int64(pages[hi].CompressedPageSize) - start
		if size > lateMaxRange || size > text.TotalCompressedSize()/2 {
			return nil, nil
		}
		builder.Reserve(selected)
		buf := make([]byte, size)
		if _, err := input.ReadAt(buf, start); err != nil {
			return nil, err
		}
		for i := lo; i <= hi; i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			page := pages[i]
			end := rows
			if i+1 < len(pages) {
				end = pages[i+1].FirstRowIndex
			}
			offset := page.Offset - start
			if err := p.appendPage(ctx, r, vi, text, buf[offset:offset+int64(page.CompressedPageSize)], ids, keyStart, page.FirstRowIndex, end, builder); err != nil {
				return nil, err
			}
			readPages++
		}
	}
	if stats != nil {
		stats.latePages.Add(int64(readPages))
		stats.lateSkipped.Add(int64(len(pages) - readPages))
	}
	return builder.NewRecordBatch(), nil
}

func validStringPages(pages []*metadata.PageLocation, n, start, size, fileSize int64) bool {
	if len(pages) < 2 || start < 4 || size <= 0 || size > fileSize-start {
		return false
	}
	off, prev := start, int64(-1)
	for i, p := range pages {
		if p == nil || p.Offset != off || p.CompressedPageSize <= 0 || (i == 0 && p.FirstRowIndex != 0) || p.FirstRowIndex <= prev || p.FirstRowIndex >= n {
			return false
		}
		off += int64(p.CompressedPageSize)
		prev = p.FirstRowIndex
	}
	return off == start+size
}

func (p *lateStringRead) appendPage(ctx context.Context, r *file.Reader, vi int, meta *metadata.ColumnChunkMetaData, raw []byte, ids []int64, keyStart, pageStart, pageEnd int64, b *array.RecordBuilder) error {
	mem := compute.GetAllocator(ctx)
	props := parquet.NewReaderProperties(mem)
	props.BufferedStreamEnabled = true
	stream, err := props.GetStream(bytes.NewReader(raw), 0, int64(len(raw)))
	if err != nil {
		return err
	}
	rows := pageEnd - pageStart
	pager, err := file.NewPageReader(stream, rows, meta.Compression(), mem, nil)
	if err != nil {
		return err
	}
	desc := r.MetaData().Schema.Column(vi)
	reader := file.NewColumnReader(desc, pager, mem, r.BufferPool()).(*file.ByteArrayColumnChunkReader)
	defer reader.Close()
	if !reader.HasNext() || int64(pager.Page().NumValues()) != rows {
		return errors.New("Parquet string page disagrees with offset index")
	}
	values := make([]parquet.ByteArray, rows)
	defs := make([]int16, rows)
	levels, count, err := reader.ReadBatchInPage(rows, values, defs, nil)
	if err != nil {
		return err
	}
	if levels != rows {
		return io.ErrUnexpectedEOF
	}
	keys := b.Field(p.keyPos).(*array.Int64Builder)
	texts := b.Field(1 - p.keyPos).(*array.StringBuilder)
	j := 0
	for i := range int(rows) {
		valid := defs[i] == desc.MaxDefinitionLevel()
		if defs[i] < 0 || defs[i] > desc.MaxDefinitionLevel() || (valid && j >= count) {
			return errors.New("invalid Parquet string definition level")
		}
		k := pageStart + int64(i) - keyStart
		if k >= 0 && k < int64(len(ids)) && p.matches(ids[k]) {
			keys.Append(ids[k])
			if valid {
				texts.BinaryBuilder.Append(values[j])
			} else {
				texts.AppendNull()
			}
		}
		if valid {
			j++
		}
	}
	if j != count {
		return errors.New("invalid Parquet string definition levels")
	}
	return nil
}

// readKeyPages is an optional replacement for reading the whole key chunk.
// A single bounded window keeps GET count independent of the number of pages.
// OffsetIndex row positions, never page ordinals, join it to the text column.
// Missing/unsupported indexes use the original key reader. Read/decode errors
// are returned, not retried against another object or silently downgraded.
// The fourth return value counts known pages for a cost fallback; the caller
// records them only after successfully decoding the complete key chunk.
func (p *lateStringRead) readKeyPages(ctx context.Context, input io.ReaderAt, r *file.Reader, ki int,
	key *metadata.ColumnChunkMetaData, n, fileSize int64, stats *ScanStats,
) ([]int64, int64, bool, int64, error) {
	ci, oi := key.GetColumnIndexLocation(), key.GetOffsetIndexLocation()
	desc := r.MetaData().Schema.Column(ki)
	validIndex := func(loc *metadata.IndexLocation) bool {
		return loc != nil && loc.Length > 0 && loc.Length <= 64<<10 && loc.Offset >= 4 && loc.Offset <= fileSize-int64(loc.Length)
	}
	if p.mayMatch == nil || key.HasDictionaryPage() || desc.SortOrder() != schema.SortSIGNED ||
		desc.ColumnOrder() != parquet.ColumnOrders.TypeDefinedOrder || !validIndex(ci) || !validIndex(oi) {
		return nil, 0, false, 0, nil
	}
	indexBytes := int64(ci.Length) + int64(oi.Length)
	// The added index traffic must be small even if selection proves dense.
	if indexBytes > key.TotalCompressedSize()/8 {
		return nil, 0, false, 0, nil
	}
	readIndex := func(loc *metadata.IndexLocation) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		buf := make([]byte, loc.Length)
		n, err := input.ReadAt(buf, loc.Offset)
		if stats != nil {
			stats.lateKeyIndexBytes.Add(int64(n))
		}
		return buf, err
	}
	raw, err := readIndex(oi)
	if err != nil {
		return nil, 0, false, 0, err
	}
	props := parquet.NewReaderProperties(compute.GetAllocator(ctx))
	pages := metadata.NewOffsetIndex(raw, props, nil).GetPageLocations()
	if !validStringPages(pages, n, key.DataPageOffset(), key.TotalCompressedSize(), fileSize) {
		return nil, 0, false, 0, nil
	}
	raw, err = readIndex(ci)
	if err != nil {
		return nil, 0, false, 0, err
	}
	index := metadata.NewColumnIndex(desc, raw, props, nil)
	lo, hi, candidates, ok := p.keyPageWindow(index, pages)
	if !ok {
		return nil, 0, false, 0, nil
	}
	if stats != nil {
		stats.lateKeyPagesTotal.Add(int64(len(pages)))
		stats.lateKeyCandidates.Add(int64(candidates))
	}
	if hi < 0 { // Every page is excluded by signed bounds.
		return []int64{}, 0, true, 0, nil
	}
	start := pages[lo].Offset
	size := pages[hi].Offset + int64(pages[hi].CompressedPageSize) - start
	if size > lateMaxRange || size+indexBytes > key.TotalCompressedSize()/2 {
		return nil, 0, false, int64(len(pages)), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, false, 0, err
	}
	buf := make([]byte, size)
	if _, err := input.ReadAt(buf, start); err != nil {
		return nil, 0, false, 0, err
	}
	keyStart, end := pages[lo].FirstRowIndex, n
	if hi+1 < len(pages) {
		end = pages[hi+1].FirstRowIndex
	}
	ids := make([]int64, end-keyStart)
	for i := lo; i <= hi; i++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, 0, err
		}
		page := pages[i]
		pageEnd := end
		if i+1 < len(pages) {
			pageEnd = pages[i+1].FirstRowIndex
		}
		offset := page.Offset - start
		stream, err := props.GetStream(bytes.NewReader(buf[offset:offset+int64(page.CompressedPageSize)]), 0, int64(page.CompressedPageSize))
		if err != nil {
			return nil, 0, false, 0, err
		}
		rows := pageEnd - page.FirstRowIndex
		pager, err := file.NewPageReader(stream, rows, key.Compression(), compute.GetAllocator(ctx), nil)
		if err != nil {
			return nil, 0, false, 0, err
		}
		reader := file.NewColumnReader(desc, pager, compute.GetAllocator(ctx), r.BufferPool()).(*file.Int64ColumnChunkReader)
		err = func() error {
			defer reader.Close()
			if !reader.HasNext() || int64(pager.Page().NumValues()) != rows {
				return errors.New("Parquet key page disagrees with offset index")
			}
			levels, count, err := reader.ReadBatchInPage(rows, ids[page.FirstRowIndex-keyStart:pageEnd-keyStart], nil, nil)
			if err != nil {
				return err
			}
			if levels != rows || int64(count) != rows {
				return io.ErrUnexpectedEOF
			}
			return nil
		}()
		if err != nil {
			return nil, 0, false, 0, err
		}
		if stats != nil {
			stats.lateKeyPages.Add(1)
		}
	}
	return ids, keyStart, true, 0, nil
}

// Only exact 8-byte, non-null, signed INT64 bounds are useful here. Do not
// assume sorting across pages, or use arithmetic that overflows at MIN/MAX.
func (p *lateStringRead) keyPageWindow(index metadata.ColumnIndex, pages []*metadata.PageLocation) (lo, hi, candidates int, ok bool) {
	nulls, mins, maxs := index.GetNullPages(), index.GetMinValues(), index.GetMaxValues()
	if p.mayMatch == nil || len(nulls) != len(pages) || len(mins) != len(pages) || len(maxs) != len(pages) ||
		(index.IsSetNullCounts() && len(index.GetNullCounts()) != len(pages)) {
		return 0, 0, 0, false
	}
	lo, hi = len(pages), -1
	for i := range pages {
		if nulls[i] || len(mins[i]) != 8 || len(maxs[i]) != 8 || (index.IsSetNullCounts() && index.GetNullCounts()[i] != 0) {
			return 0, 0, 0, false
		}
		minValue, maxValue := int64(binary.LittleEndian.Uint64(mins[i])), int64(binary.LittleEndian.Uint64(maxs[i]))
		if minValue > maxValue {
			return 0, 0, 0, false
		}
		if p.mayMatch(minValue, maxValue) {
			lo, hi = min(lo, i), i
			candidates++
		}
	}
	return lo, hi, candidates, true
}
