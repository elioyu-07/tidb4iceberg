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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/stretchr/testify/require"
)

func TestIcebergRuntimePartitionProjection(t *testing.T) {
	const fieldID = 1000
	for _, tc := range []struct {
		transform iceberg.Transform
		typ       iceberg.Type
		key       iceberg.Literal
		expected  any
	}{
		{iceberg.BucketTransform{NumBuckets: 8}, iceberg.Int32Type{}, iceberg.NewLiteral(int32(8)), int32(7)},
		{iceberg.TruncateTransform{Width: 10}, iceberg.Int32Type{}, iceberg.NewLiteral(int32(math.MinInt32)), int32(2147483646)},
		{iceberg.TruncateTransform{Width: 10}, iceberg.Int64Type{}, iceberg.NewLiteral(int64(math.MinInt64)), int64(9223372036854775806)},
		{iceberg.TruncateTransform{Width: 2}, iceberg.StringType{}, iceberg.NewLiteral("中𠮷x"), "中𠮷"},
		{iceberg.YearTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), int32(-1)},
		{iceberg.MonthTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), int32(-1)},
		{iceberg.DayTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), iceberg.Date(-1)},
		{iceberg.HourTransform{}, iceberg.TimestampTzType{}, iceberg.NewLiteral(iceberg.Timestamp(-1)), int32(-1)},
	} {
		field := iceberg.PartitionField{FieldID: fieldID, SourceIDs: []int{1}, Transform: tc.transform}
		ops := 4
		projected, budgetHit := projectRuntimeSpec(field, []iceberg.Type{tc.typ}, []iceberg.Literal{tc.key}, 1, &ops)
		require.False(t, budgetHit)
		require.NotNil(t, projected)
		want, ok := projected.normalize(tc.expected)
		require.True(t, ok)
		require.Contains(t, projected.values, want, tc.transform.String())
	}
	ops := 4
	field := iceberg.PartitionField{FieldID: fieldID, SourceIDs: []int{1}, Transform: iceberg.TruncateTransform{Width: 10}}
	projected, budgetHit := projectRuntimeSpec(field, []iceberg.Type{iceberg.Int64Type{}, iceberg.Int32Type{}},
		[]iceberg.Literal{iceberg.NewLiteral(int64(math.MinInt32))}, 2, &ops)
	require.False(t, budgetHit)
	require.Contains(t, projected.values, runtimePartitionValue{number: 2147483646})
	require.Contains(t, projected.values, runtimePartitionValue{number: -2147483650})
	projected, budgetHit = projectRuntimeSpec(field, []iceberg.Type{iceberg.Int64Type{}, iceberg.Int32Type{}},
		[]iceberg.Literal{iceberg.NewLiteral(int64(math.MinInt32))}, 1, &ops)
	require.True(t, budgetHit)
	require.Nil(t, projected)
}

func TestIcebergLargeBucketProjectionAcrossSpecs(t *testing.T) {
	oldBucket := iceberg.BucketTransform{NumBuckets: 8}
	newBucket := iceberg.BucketTransform{NumBuckets: 16}
	projected := &RuntimeBucketProjection{narrow: true, fieldID: 1, buckets: map[int32]runtimeBucketSpec{
		1: {fieldID: 1000, transform: oldBucket},
		2: {fieldID: 1001, transform: newBucket},
	}}
	wantNew := make(map[runtimePartitionValue]struct{})
	var keys int
	for i := range int32(50000) {
		value := iceberg.Optional[iceberg.Literal]{Val: iceberg.NewLiteral(i), Valid: true}
		if oldBucket.Apply(value).Val.Any() != int32(0) {
			continue
		}
		require.True(t, projected.Add(int64(i)))
		wantNew[runtimePartitionValue{number: int64(newBucket.Apply(value).Val.Any().(int32))}] = struct{}{}
		keys++
		if keys == 4097 {
			break
		}
	}
	require.Equal(t, 4097, keys)
	filter := projected.Filter()
	require.Equal(t, map[runtimePartitionValue]struct{}{{number: 0}: {}}, filter.projected[1].values)
	require.Equal(t, wantNew, filter.projected[2].values)
	require.NotContains(t, filter.projected, int32(3))

	projected.Reset()
	require.Nil(t, projected.Filter().projected)
	require.NotEmpty(t, filter.projected[1].values)
	projected.ops = maxRuntimeProjections
	require.False(t, projected.Add(1))
}

func TestIcebergJoinCostFallback(t *testing.T) {
	const fieldID = 20
	est := &ScanEstimate{Files: 8, Bytes: 32 << 10, PartitionNDV: map[int64]int64{fieldID: 8}}
	require.Equal(t, "high estimated partition coverage", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 1, true))
	est.Files = 1
	require.Equal(t, "small candidate scan", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 8, false))
}

func TestIcebergSplitScanEstimate(t *testing.T) {
	const mib = int64(1 << 20)
	newFile := func(name string, rows, size int64) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData,
			name, iceberg.ParquetFile, nil, nil, nil, rows, size)
		require.NoError(t, err)
		return b.Build()
	}
	f := newFile("first.parquet", 1000000, 128*mib)
	tasks := make([]table.FileScanTask, 4)
	for i := range tasks {
		tasks[i] = table.FileScanTask{File: f, Start: int64(i) * 32 * mib, Length: 32 * mib}
	}
	require.Equal(t, &ScanEstimate{Rows: 1000000, Bytes: 128 * mib, Files: 1, Tasks: 4, ScanBytes: 128 * mib, FromFiles: true}, summarizeIcebergTasks(tasks))
	require.Equal(t, &ScanEstimate{Rows: 1000000, Bytes: 128 * mib, Files: 1, Tasks: 2, ScanBytes: 64 * mib, FromFiles: true}, summarizeIcebergTasks(tasks[2:]))
	g := newFile("second.parquet", 2000, 8*mib)
	tasks = append(tasks, table.FileScanTask{File: g, Length: 8 * mib})
	require.Equal(t, &ScanEstimate{Rows: 1002000, Bytes: 136 * mib, Files: 2, Tasks: 5, ScanBytes: 136 * mib, FromFiles: true}, summarizeIcebergTasks(tasks))
}

func TestIcebergIntegerDistinctUpper(t *testing.T) {
	const id = 1
	typ := iceberg.Int64Type{}
	raw := func(n int64) []byte {
		b, err := iceberg.NewLiteral(n).MarshalBinary()
		require.NoError(t, err)
		return b
	}
	file := func(path string, lo, hi int64, missing, allNull bool) table.FileScanTask {
		b, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, 100, 128)
		require.NoError(t, err)
		if allNull {
			b.NullValueCounts(map[int]int64{id: 100})
		} else if !missing {
			b.LowerBoundValues(map[int][]byte{id: raw(lo)}).UpperBoundValues(map[int][]byte{id: raw(hi)})
		}
		return table.FileScanTask{File: b.Build(), Length: 128}
	}
	fields := map[int64]iceberg.Type{id: typ}
	a := file("a", -5, 5, false, false)
	b := file("b", 0, 10, false, false)
	n := file("n", 0, 0, false, true)
	ctx := context.Background()
	ndv, bounds := estimateIntegerFileStats(ctx, []table.FileScanTask{a, a, b, n}, fields, 300)
	require.Equal(t, map[int64]int64{id: 16}, ndv)
	require.Empty(t, bounds)
	ndv, bounds = estimateIntegerFileStats(ctx, []table.FileScanTask{a, file("unknown", 0, 0, true, false)}, fields, 200)
	require.Empty(t, ndv)
	require.Empty(t, bounds)
	ndv, bounds = estimateIntegerFileStats(ctx, []table.FileScanTask{file("wide", math.MinInt64, math.MaxInt64, false, false)}, fields, 100)
	require.Equal(t, map[int64]int64{id: 100}, ndv)
	require.Empty(t, bounds)
	// The shared endpoint 5 can match both a and c. A duplicate split
	// should count once, and the disjoint file at the maximum int is safe.
	c := file("c", 5, 9, false, false)
	d := file("d", math.MaxInt64, math.MaxInt64, false, false)
	_, bounds = estimateIntegerFileStats(ctx, []table.FileScanTask{a, a, c, d}, fields, 300)
	require.Equal(t, integerKeyFileBound{files: 2, bytes: 256}, bounds[id])
}

func TestIcebergRuntimePruningSavings(t *testing.T) {
	const partitionKey, fileKey = 1, 2
	s := &ScanEstimate{FromFiles: true, Bytes: 10000, ScanBytes: 10000, Files: 8,
		PartitionNDV: map[int64]int64{partitionKey: 4}, MaxIdentityPartitionBytes: map[int64]int64{partitionKey: 2500},
		MaxIdentityPartitionFiles: map[int64]int64{partitionKey: 2},
		integerKeyFileBounds:      map[int64]integerKeyFileBound{fileKey: {files: 1, bytes: 1500}}}
	require.Equal(t, externaltable.RuntimePruningEstimate{ByteFraction: .75, FilesSaved: 6, WaitBytes: 320}, s.RuntimePruningSavings(partitionKey, 2, 1, true))
	fileSavings := s.RuntimePruningSavings(fileKey, 2, 1, true)
	require.Equal(t, externaltable.RuntimePruningEstimate{ByteFraction: .85, FilesSaved: 7, WaitBytes: 320}, fileSavings)
	require.Equal(t, .75, fileSavings.CostByteFraction())
	require.EqualValues(t, 8180, fileSavings.NetBytes(s.ScanBytes))
	require.Empty(t, s.RuntimePruningSavings(partitionKey, 4, 4, true))
	require.Empty(t, s.RuntimePruningSavings(fileKey, 16, 8, true))
	require.Empty(t, s.RuntimePruningSavings(fileKey, 2, 1, false))
	require.Empty(t, s.RuntimePruningSavings(3, 2, 1, true))
	s.MaxIdentityPartitionBytes[partitionKey] = 9500
	require.Empty(t, s.RuntimePruningSavings(partitionKey, 2, 1, true))
}

func TestIcebergFooterCacheIsolationAndBudget(t *testing.T) {
	cache := &parquetFooterCache{maxBytes: 1024, maxEntries: 2}
	key := parquetFooterKey{scope: "catalog-a", endpoint: "s3-a", location: "s3://b/a/f.parquet",
		object: s3ObjectIdentity{validator: "etag-a", size: 42}, offset: 34, length: 8}
	original := []byte("0000PAR1")
	cache.put(key, original)
	original[0] = 'x'
	got, ok := cache.get(key)
	require.True(t, ok)
	require.Equal(t, []byte("0000PAR1"), got)
	for _, change := range []func(*parquetFooterKey){
		func(k *parquetFooterKey) { k.scope = "catalog-b" }, func(k *parquetFooterKey) { k.endpoint = "s3-b" },
		func(k *parquetFooterKey) { k.object.validator = "etag-b" }, func(k *parquetFooterKey) { k.object.version = "v2" },
		func(k *parquetFooterKey) { k.object.validator = "" },
	} {
		other := key
		change(&other)
		_, ok = cache.get(other)
		require.False(t, ok)
	}
	for i := 0; i < 8; i++ {
		other := key
		other.offset = int64(i)
		cache.put(other, []byte("0000PAR1"))
	}
	require.LessOrEqual(t, cache.bytes, 1024)
	require.LessOrEqual(t, len(cache.entries), 2)
	_, ok = cache.get(key)
	require.False(t, ok)
}

type s3RangeStatusError int

func (e s3RangeStatusError) Error() string       { return http.StatusText(int(e)) }
func (e s3RangeStatusError) HTTPStatusCode() int { return int(e) }

func TestIcebergPinnedS3Range(t *testing.T) {
	for _, test := range []struct {
		name, originalVersion, currentVersion string
		currentError, oldVersionError         s3RangeStatusError
		versionOnly                           bool
		want                                  error
	}{
		{name: "current", originalVersion: "v1", currentVersion: "v1"},
		{name: "version without ETag", originalVersion: "v1", currentVersion: "v2", versionOnly: true},
		{name: "replaced unversioned", currentError: http.StatusPreconditionFailed, want: errIcebergObjectChanged},
		{name: "retained null version", originalVersion: "null", currentError: http.StatusPreconditionFailed},
		{name: "replaced versioned", originalVersion: "v1", currentError: http.StatusPreconditionFailed},
		{name: "same validator new version", originalVersion: "v1", currentVersion: "v2"},
		{name: "old version unavailable", originalVersion: "v1", currentError: http.StatusPreconditionFailed,
			oldVersionError: http.StatusNotFound, want: errIcebergObjectChanged},
		{name: "old version unauthorized", originalVersion: "v1", currentError: http.StatusPreconditionFailed,
			oldVersionError: http.StatusForbidden, want: errIcebergObjectChanged},
	} {
		t.Run(test.name, func(t *testing.T) {
			object := s3ObjectIdentity{validator: "etag-a", version: test.originalVersion, size: 10}
			if test.versionOnly {
				object.validator = ""
			}
			var requests []string
			getRange := func(_ context.Context, key string, offset, length int64, validator, version string) (*s3.GetObjectOutput, error) {
				require.Equal(t, "path.parquet", key)
				require.Equal(t, object.validator, validator)
				require.EqualValues(t, 4, offset)
				require.EqualValues(t, 4, length)
				requests = append(requests, version)
				if version == "" {
					if test.currentError != 0 {
						return nil, test.currentError
					}
					version = test.currentVersion
				} else {
					require.Equal(t, test.originalVersion, version)
					if test.oldVersionError != 0 {
						return nil, test.oldVersionError
					}
				}
				body := "same"
				if version != object.version {
					body = "next"
				}
				return &s3.GetObjectOutput{
					ETag: aws.String(object.validator), VersionId: aws.String(version),
					ContentLength: aws.Int64(4), ContentRange: aws.String("bytes 4-7/10"),
					Body: io.NopCloser(strings.NewReader(body)),
				}, nil
			}
			buf := make([]byte, 4)
			n, err := readPinnedS3Range(context.Background(), getRange, "path.parquet", object, buf, 4)
			if test.want != nil {
				require.ErrorIs(t, err, test.want)
				require.Zero(t, n)
			} else {
				require.NoError(t, err)
				require.Equal(t, "same", string(buf[:n]))
			}
			if object.version != "" && test.currentVersion != object.version {
				require.Equal(t, []string{"", object.version}, requests)
			} else {
				require.Equal(t, []string{""}, requests)
			}
		})
	}
}

type openS3TestFile struct {
	icebergio.File
	version string
	closed  bool
}

func (f *openS3TestFile) As(target any) bool {
	out, ok := target.(*s3.GetObjectOutput)
	if ok {
		*out = s3.GetObjectOutput{
			ETag: aws.String("same-etag"), VersionId: aws.String(f.version), ContentLength: aws.Int64(12),
		}
	}
	return ok
}

func (f *openS3TestFile) Close() error {
	f.closed = true
	return nil
}

func TestIcebergScanDoesNotSwitchVersionsBetweenSplits(t *testing.T) {
	const location = "s3://bucket/data/file.parquet"
	root, err := url.Parse("s3://bucket/data")
	require.NoError(t, err)
	version := "v1"
	var file *openS3TestFile
	fsys := rootedIcebergIO{
		root: root, s3Context: context.Background(),
		dataPaths: map[string]int64{location: 12},
		open: func(string) (icebergio.File, error) {
			file = &openS3TestFile{version: version}
			return file, nil
		},
		readObjectRange: func(path string, object s3ObjectIdentity, p []byte, offset int64) (int, error) {
			require.Equal(t, location, path)
			require.Equal(t, "v1", object.version)
			require.Zero(t, offset)
			return copy(p, "data"), nil
		},
	}
	first, err := fsys.Open(location)
	require.NoError(t, err)
	defer first.Close()
	buf := make([]byte, 4)
	n, err := first.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, "data", string(buf[:n]))
	second, err := fsys.Open(location)
	require.NoError(t, err)
	require.NoError(t, second.Close())
	version = "v2"
	_, err = fsys.Open(location)
	require.ErrorIs(t, err, errIcebergObjectChanged)
	require.True(t, file.closed)
}

func TestIcebergS3RangePinsObjectWithoutFooterCache(t *testing.T) {
	const location = "s3://bucket/data/customer../file.parquet"
	const oldETag = `"original"`
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(cfg *config.Config) { cfg.Iceberg.FooterCache = false })

	var overwritten atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/bucket/data/customer..__0x2f__file.parquet" {
			t.Errorf("unexpected S3 request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", oldETag)
		switch r.Header.Get("Range") {
		case "bytes=0-0":
			w.Header().Set("Content-Length", "1")
			w.Header().Set("Content-Range", "bytes 0-0/8")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "A")
		case "":
			w.Header().Set("Content-Length", "8")
			_, _ = io.WriteString(w, "AAAAAAAA")
		case "bytes=0-3":
			if r.Header.Get("If-Match") != oldETag {
				t.Error("initial range did not use the opened ETag")
			}
			w.Header().Set("Content-Range", "bytes 0-3/8")
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "AAAA")
		case "bytes=4-7":
			if !overwritten.Load() || r.Header.Get("If-Match") != oldETag {
				t.Error("range after overwrite did not use the opened ETag")
			}
			w.Header().Set("ETag", `"replacement"`)
			w.WriteHeader(http.StatusPreconditionFailed)
		default:
			t.Errorf("unexpected S3 range: %s", r.Header.Get("Range"))
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")

	fsys, closer, err := openDataRoot(t.Context(), config.IcebergCatalog{DataRoot: "s3://bucket/data"})
	require.NoError(t, err)
	defer closer.Close()
	fsys.dataPaths = map[string]int64{location: 8}
	file, err := fsys.Open(location)
	require.NoError(t, err)
	defer file.Close()
	require.Empty(t, fsys.cacheScope)

	buf := make([]byte, 4)
	n, err := file.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, "AAAA", string(buf[:n]))
	overwritten.Store(true)
	n, err = file.ReadAt(buf, 4)
	require.ErrorIs(t, err, errIcebergObjectChanged)
	require.Zero(t, n)
}

func TestIcebergS3BoundedOpen(t *testing.T) {
	for _, tc := range []string{"normal", "empty", "404", "ignored range", "403", "416", "bad range", "bad length", "missing range", "missing identity", "truncated", "versioned", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			var mu sync.Mutex
			var requests []string
			var replaced atomic.Bool
			canceled := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				br := r.Header.Get("Range")
				mu.Lock()
				requests = append(requests, br+"@"+r.URL.Query().Get("versionId"))
				mu.Unlock()
				if r.Method != http.MethodGet {
					t.Error("HEAD not permitted")
					w.WriteHeader(403)
					return
				}
				if tc == "404" {
					w.WriteHeader(404)
					return
				}
				if tc == "403" {
					w.WriteHeader(403)
					return
				}
				if tc == "416" || tc == "empty" && br != "" {
					w.WriteHeader(416)
					return
				}
				if tc != "missing identity" {
					w.Header().Set("ETag", `"a"`)
				}
				if tc == "empty" {
					w.Header().Set("Content-Length", "0")
					return
				}
				if tc == "versioned" {
					w.Header().Set("x-amz-version-id", "v1")
					if replaced.Load() && r.URL.Query().Get("versionId") != "v1" {
						w.WriteHeader(412)
						return
					}
					if br != "bytes=0-0" {
						require.Equal(t, `"a"`, r.Header.Get("If-Match"))
					}
				}
				if tc == "ignored range" || br == "" {
					w.Header().Set("Content-Length", "8")
					_, _ = io.WriteString(w, "ABCDEFGH")
					return
				}
				var start, end int
				if _, err := fmt.Sscanf(br, "bytes=%d-%d", &start, &end); err != nil || start < 0 || end >= 8 || start > end {
					t.Errorf("invalid Range %q", br)
					w.WriteHeader(400)
					return
				}
				cr := fmt.Sprintf("bytes %d-%d/8", start, end)
				if tc == "bad range" {
					cr = "bytes 1-1/8"
				}
				if tc != "missing range" {
					w.Header().Set("Content-Range", cr)
				}
				length := end - start + 1
				if tc == "bad length" {
					length = 2
				}
				w.Header().Set("Content-Length", fmt.Sprint(length))
				w.WriteHeader(206)
				if tc == "cancel" {
					w.(http.Flusher).Flush()
					close(canceled)
					<-r.Context().Done()
					return
				}
				if tc != "truncated" {
					_, _ = io.WriteString(w, "ABCDEFGH"[start:end+1])
				}
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_ACCESS_KEY_ID", "test")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fsys, closer, err := openDataRoot(ctx, config.IcebergCatalog{DataRoot: "s3://bucket/data"})
			require.NoError(t, err)
			defer closer.Close()
			loc := "s3://bucket/data/file.parquet"
			fsys.dataPaths = map[string]int64{loc: 8}
			if tc == "cancel" {
				go func() { <-canceled; cancel() }()
			}
			file, err := fsys.Open(loc)
			switch tc {
			case "404", "403", "416", "bad range", "bad length", "missing range", "missing identity", "truncated", "cancel":
				require.Error(t, err)
				require.Nil(t, file)
				if tc == "404" {
					require.ErrorIs(t, err, fs.ErrNotExist)
				}
				if tc == "cancel" {
					require.True(t, errors.Is(err, context.Canceled), err)
				}
				return
			}
			require.NoError(t, err)
			defer file.Close()
			stat, err := file.Stat()
			require.NoError(t, err)
			if tc == "empty" {
				require.Zero(t, stat.Size())
				n, err := file.Read(make([]byte, 1))
				require.Zero(t, n)
				require.ErrorIs(t, err, io.EOF)
				n, err = file.ReadAt(make([]byte, 1), 0)
				require.Zero(t, n)
				require.ErrorIs(t, err, io.EOF)
				mu.Lock()
				require.Equal(t, []string{"bytes=0-0@", "@"}, requests)
				mu.Unlock()
				return
			}
			require.EqualValues(t, 8, stat.Size())
			// Seeking to discover the size must not trigger a lazy full transfer.
			n, err := file.Seek(0, io.SeekEnd)
			require.NoError(t, err)
			require.EqualValues(t, 8, n)
			n, err = file.Seek(0, io.SeekStart)
			require.NoError(t, err)
			require.Zero(t, n)
			mu.Lock()
			require.Len(t, requests, 1)
			mu.Unlock()
			replaced.Store(true)
			got, err := io.ReadAll(file)
			require.NoError(t, err)
			require.Equal(t, "ABCDEFGH", string(got))
			_, err = file.Seek(4, io.SeekStart)
			require.NoError(t, err)
			if tc != "ignored range" {
				got, err = io.ReadAll(file)
				require.NoError(t, err)
				require.Equal(t, "EFGH", string(got))
			}
			b := make([]byte, 4)
			_, err = file.ReadAt(b, 2)
			if tc == "ignored range" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, "CDEF", string(b))
			}
			require.NoError(t, file.Close())
			_, err = file.Read(b)
			require.Error(t, err)
		})
	}
}

// Probing is selected from known scan paths, never by an extension or globally
// rewriting GET requests. Streaming manifests and estimates remain unchanged.
func TestIcebergS3ProbeDispatch(t *testing.T) {
	root, err := url.Parse("s3://bucket/data")
	require.NoError(t, err)
	const data = "s3://bucket/data/a.parquet"
	const deletion = "s3://bucket/data/delete.parquet"
	const manifest = "s3://bucket/data/manifest.avro"
	var full, probe []string
	open := func(loc string) (icebergio.File, error) {
		full = append(full, loc)
		return &openS3TestFile{version: "v1"}, nil
	}
	fsys := rootedIcebergIO{root: root, open: open, openScanObject: func(loc string) (icebergio.File, error) {
		probe = append(probe, loc)
		return &openS3TestFile{version: "v1"}, nil
	}, dataPaths: map[string]int64{data: 12}, deletePaths: map[string]struct{}{deletion: {}}}
	for _, loc := range []string{data, deletion, manifest} {
		file, err := fsys.Open(loc)
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	require.Equal(t, []string{data, deletion}, probe)
	require.Equal(t, []string{manifest}, full)
}

// A 200-only endpoint allows sequential GET and rewind; it cannot serve ReadAt.
func TestIcebergS3RewindWithoutRange(t *testing.T) {
	for _, useProbe := range []bool{false, true} {
		t.Run(fmt.Sprintf("probe-%t", useProbe), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("ETag", `"a"`)
				w.Header().Set("Content-Length", "8")
				_, _ = io.WriteString(w, "ABCDEFGH")
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_ACCESS_KEY_ID", "test")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			fsys, closer, err := openDataRoot(t.Context(), config.IcebergCatalog{DataRoot: "s3://bucket/data"})
			require.NoError(t, err)
			defer closer.Close()
			loc := "s3://bucket/data/file.parquet"
			fsys.dataPaths = map[string]int64{loc: 8}
			if !useProbe {
				fsys.openScanObject = nil
			}
			file, err := fsys.Open(loc)
			require.NoError(t, err)
			defer file.Close()
			for i := 0; i < 2; i++ {
				if i > 0 {
					_, err = file.Seek(0, io.SeekStart)
					require.NoError(t, err)
				}
				got, err := io.ReadAll(file)
				require.NoError(t, err, "read #%d", i+1)
				require.Equal(t, "ABCDEFGH", string(got))
			}
			_, err = file.ReadAt(make([]byte, 2), 2)
			require.Error(t, err)
			// The sequential exception must not leak into whole-object ReadAt.
			_, err = file.ReadAt(make([]byte, 8), 0)
			require.Error(t, err)
		})
	}
}

// Reopening a stream must not turn a range-ignoring endpoint into an unchecked
// source of a newer object. Exercise the real S3 adapter, not only a fake body.
func TestIcebergS3RewindPinnedStream(t *testing.T) {
	for _, tc := range []string{"etag changed", "version changed", "retained version", "version only", "length changed", "truncated", "bad range", "missing range 206", "cancel before reopen", "cancel during reopen"} {
		t.Run(tc, func(t *testing.T) {
			var rewound atomic.Bool
			started := make(chan struct{})
			aborted := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc != "version only" {
					w.Header().Set("ETag", `"a"`)
				}
				versioned := tc == "version changed" || tc == "retained version" || tc == "version only"
				if versioned {
					w.Header().Set("x-amz-version-id", "v1")
				}
				if rewound.Load() {
					if tc != "version only" {
						require.Equal(t, `"a"`, r.Header.Get("If-Match"))
					}
					require.Equal(t, "bytes=0-7", r.Header.Get("Range"))
					switch tc {
					case "etag changed":
						// Even an endpoint ignoring If-Match must not mix objects.
						w.Header().Set("ETag", `"b"`)
					case "version changed", "retained version", "version only":
						if r.URL.Query().Get("versionId") == "" {
							// Same ETag, different version: version also matters.
							w.Header().Set("x-amz-version-id", "v2")
						} else {
							require.Equal(t, "v1", r.URL.Query().Get("versionId"))
							if tc == "version changed" {
								w.WriteHeader(http.StatusNotFound)
								return
							}
						}
					case "length changed":
						w.Header().Set("Content-Length", "9")
						_, _ = io.WriteString(w, "ABCDEFGHI")
						return
					case "cancel during reopen":
						w.Header().Set("Content-Length", "8")
						w.(http.Flusher).Flush()
						close(started)
						<-r.Context().Done()
						close(aborted)
						return
					case "cancel before reopen":
						t.Error("canceled read must not open a stream")
					case "bad range":
						w.Header().Set("Content-Range", "bytes 1-7/8")
					case "missing range 206":
						w.Header().Set("Content-Length", "8")
						w.WriteHeader(http.StatusPartialContent)
						_, _ = io.WriteString(w, "ABCDEFGH")
						return
					}
				}
				w.Header().Set("Content-Length", "8")
				body := "ABCDEFGH"
				if rewound.Load() && tc == "truncated" {
					body = "AB"
				}
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_ACCESS_KEY_ID", "test")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fsys, closer, err := openDataRoot(ctx, config.IcebergCatalog{DataRoot: "s3://bucket/data"})
			require.NoError(t, err)
			defer closer.Close()
			loc := "s3://bucket/data/file.parquet"
			fsys.dataPaths = map[string]int64{loc: 8}
			file, err := fsys.Open(loc)
			require.NoError(t, err)
			defer file.Close()
			got, err := io.ReadAll(file)
			require.NoError(t, err)
			require.Equal(t, "ABCDEFGH", string(got))
			_, err = file.Seek(0, io.SeekStart)
			require.NoError(t, err)
			rewound.Store(true)
			if tc == "cancel before reopen" {
				cancel()
			}
			if tc == "cancel during reopen" {
				go func() { <-started; cancel() }()
			}
			got, err = io.ReadAll(file)
			switch tc {
			case "retained version", "version only":
				require.NoError(t, err)
				require.Equal(t, "ABCDEFGH", string(got))
			case "etag changed", "version changed":
				require.ErrorIs(t, err, errIcebergObjectChanged)
				require.Empty(t, got)
			case "cancel before reopen", "cancel during reopen":
				require.ErrorIs(t, err, context.Canceled)
				require.Empty(t, got)
				if tc == "cancel during reopen" {
					<-aborted
				}
			case "truncated":
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.Equal(t, "AB", string(got))
			default:
				require.Error(t, err)
				require.Empty(t, got)
			}
		})
	}
}
