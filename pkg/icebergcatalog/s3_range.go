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
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"gocloud.dev/blob"
	"gocloud.dev/gcerrors"
)

var (
	errIcebergObjectChanged  = errors.New("Iceberg data object changed during the scan")
	errIcebergObjectIdentity = errors.New("Iceberg S3 object identity is unavailable")
)

type s3ObjectIdentity struct {
	validator string
	version   string
	size      int64
}

func openedS3Object(file any) (s3ObjectIdentity, error) {
	if file, ok := file.(*s3ScanObjectFile); ok {
		return file.object, nil
	}
	reader, ok := file.(interface{ As(any) bool })
	var output s3.GetObjectOutput
	if !ok || !reader.As(&output) || output.ContentLength == nil || *output.ContentLength < 0 {
		return s3ObjectIdentity{}, errIcebergObjectIdentity
	}
	id := s3ObjectIdentity{
		validator: aws.ToString(output.ETag),
		version:   aws.ToString(output.VersionId),
		size:      *output.ContentLength,
	}
	if id.validator == "" && (id.version == "" || id.version == "null") {
		return s3ObjectIdentity{}, errIcebergObjectIdentity
	}
	return id, nil
}

func (id s3ObjectIdentity) matches(output *s3.GetObjectOutput) bool {
	return (id.validator == "" || aws.ToString(output.ETag) == id.validator) &&
		(id.version == "" || aws.ToString(output.VersionId) == id.version)
}

type getS3ObjectRange func(ctx context.Context, key string, offset, length int64, validator, version string) (*s3.GetObjectOutput, error)

func openS3ObjectRange(ctx context.Context, bucket *blob.Bucket, key string, offset, length int64, validator, version string) (*s3.GetObjectOutput, error) {
	// Use the same blob driver for the open and every range so both address
	// the same S3 key, including keys that the driver escapes.
	reader, err := bucket.NewRangeReader(ctx, key, offset, length, &blob.ReaderOptions{
		BeforeRead: func(as func(any) bool) error {
			var input *s3.GetObjectInput
			if !as(&input) {
				return errIcebergObjectIdentity
			}
			if validator != "" {
				input.IfMatch = aws.String(validator)
			}
			if version != "" {
				input.VersionId = aws.String(version)
			}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	var output s3.GetObjectOutput
	if !reader.As(&output) {
		_ = reader.Close()
		return nil, errIcebergObjectIdentity
	}
	output.Body = reader
	return &output, nil
}

func readPinnedS3Range(ctx context.Context, getRange getS3ObjectRange, key string, object s3ObjectIdentity, p []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative S3 range offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if offset >= object.size {
		return 0, io.EOF
	}
	length := min(int64(len(p)), object.size-offset)
	output, err := pinnedS3ObjectRange(ctx, getRange, key, object, offset, length)
	if err != nil {
		return 0, err
	}
	defer output.Body.Close()
	n, err := io.ReadFull(output.Body, p[:length])
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}

func pinnedS3ObjectRange(ctx context.Context, getRange getS3ObjectRange, key string, object s3ObjectIdentity, offset, length int64) (*s3.GetObjectOutput, error) {
	return pinnedS3ObjectResponse(ctx, getRange, key, object, offset, length, false)
}

// Only sequential reads starting at zero may accept an ordinary whole-object
// response. Random reads must retain strict Content-Range validation, even when
// the requested range happens to cover the entire object.
func pinnedS3ObjectResponse(ctx context.Context, getRange getS3ObjectRange, key string, object s3ObjectIdentity, offset, length int64, sequential bool) (*s3.GetObjectOutput, error) {
	output, err := getRange(ctx, key, offset, length, object.validator, "")
	if err != nil {
		var status interface{ HTTPStatusCode() int }
		if !errors.As(err, &status) || (status.HTTPStatusCode() != http.StatusPreconditionFailed &&
			status.HTTPStatusCode() != http.StatusNotFound) {
			return nil, err
		}
	}
	if err != nil || !object.matches(output) {
		if output != nil {
			_ = output.Body.Close()
		}
		if object.version == "" {
			return nil, errIcebergObjectChanged
		}
		// Try the current version first so ordinary reads only require
		// GetObject permission. Reopening an old version can require more.
		output, err = getRange(ctx, key, offset, length, object.validator, object.version)
		if err != nil {
			return nil, errIcebergObjectChanged
		}
		if !object.matches(output) {
			_ = output.Body.Close()
			return nil, errIcebergObjectChanged
		}
	}
	validRange := aws.ToInt64(output.ContentLength) == length &&
		aws.ToString(output.ContentRange) == fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, object.size)
	validStream := false
	if !validRange && sequential && offset == 0 && length == object.size &&
		output.ContentLength != nil && *output.ContentLength == object.size && aws.ToString(output.ContentRange) == "" {
		response, _ := awsmiddleware.GetRawResponse(output.ResultMetadata).(*smithyhttp.Response)
		validStream = response != nil && response.StatusCode == http.StatusOK
	}
	if !validRange && !validStream {
		_ = output.Body.Close()
		return nil, errors.New("Iceberg S3 range does not match the requested bytes")
	}
	return output, nil
}

// Only known data/delete objects use a bounded identity probe. Manifests and
// estimate readers still use blobfs.Open and retain their streaming behavior.
// Do not use HEAD: GetObject permission need not include it.
func openS3ScanObject(ctx context.Context, bucket *blob.Bucket, key, location string, getRange getS3ObjectRange) (_ *s3ScanObjectFile, err error) {
	// Match blobfs.Open's fs.NotExist classification and path context.
	defer func() {
		if err != nil {
			if gcerrors.Code(err) == gcerrors.NotFound {
				err = fs.ErrNotExist
			}
			err = &fs.PathError{Op: "open", Path: location, Err: err}
		}
	}()
	r, err := bucket.NewRangeReader(ctx, key, 0, 1, nil)
	if err != nil {
		var status interface{ HTTPStatusCode() int }
		if !errors.As(err, &status) || status.HTTPStatusCode() != http.StatusRequestedRangeNotSatisfiable {
			return nil, err
		}
		// Empty S3 objects cannot satisfy bytes=0-0. Use the old GET behavior,
		// not a guessed zero size or a new HEAD permission requirement.
		r, err = bucket.NewReader(ctx, key, nil)
		if err != nil {
			return nil, err
		}
	}
	keep := false
	defer func() {
		if !keep {
			_ = r.Close()
		}
	}()
	var out s3.GetObjectOutput
	if !r.As(&out) {
		return nil, errIcebergObjectIdentity
	}
	object, err := openedS3Object(r)
	if err != nil {
		return nil, err
	}
	response, ok := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response)
	if !ok || (response.StatusCode != http.StatusOK && response.StatusCode != http.StatusPartialContent) {
		return nil, errIcebergObjectIdentity
	}
	file := &s3ScanObjectFile{ctx: ctx, key: key, object: object, getRange: getRange, name: path.Base(location), modTime: r.ModTime()}
	if cr := aws.ToString(out.ContentRange); cr != "" {
		total := strings.TrimPrefix(cr, "bytes 0-0/")
		size, err := strconv.ParseInt(total, 10, 64)
		if err != nil || size <= 0 || response.StatusCode != http.StatusPartialContent || aws.ToInt64(out.ContentLength) != 1 || cr != fmt.Sprintf("bytes 0-0/%d", size) {
			return nil, errors.New("Iceberg S3 probe does not match the requested bytes")
		}
		file.object.size = size
		// Consume exactly the bounded body before close, allowing connection reuse.
		var b [1]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
	} else {
		if response.StatusCode != http.StatusOK {
			return nil, errors.New("Iceberg S3 probe is missing Content-Range")
		}
		// A service that ignores Range can still provide its ordinary stream.
		// ReadAt retains the pre-existing strict Content-Range validation.
		file.stream = r
		keep = true
	}
	return file, nil
}

type s3ScanObjectFile struct {
	ctx          context.Context
	key, name    string
	object       s3ObjectIdentity
	getRange     getS3ObjectRange
	modTime      time.Time
	offset       int64
	stream       io.ReadCloser
	streamOffset int64
	closed       bool
}

func (f *s3ScanObjectFile) ReadAt(p []byte, offset int64) (int, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	return readPinnedS3Range(f.ctx, f.getRange, f.key, f.object, p, offset)
}

// The streaming fallback is lazy, but remains a stream rather than repeated
// small ReadAt requests. Identity and length remain pinned; a whole-object 200
// is also valid when reopening at zero on an endpoint that ignores Range.
func (f *s3ScanObjectFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if f.offset >= f.object.size {
		return 0, io.EOF
	}
	if f.stream != nil && f.streamOffset != f.offset {
		_ = f.stream.Close()
		f.stream = nil
	}
	if f.stream == nil {
		out, err := pinnedS3ObjectResponse(f.ctx, f.getRange, f.key, f.object, f.offset, f.object.size-f.offset, true)
		if err != nil {
			return 0, err
		}
		f.stream = out.Body
		f.streamOffset = f.offset
	}
	n, err := f.stream.Read(p)
	f.offset += int64(n)
	f.streamOffset += int64(n)
	return n, err
}

func (f *s3ScanObjectFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	next := f.offset
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next += offset
	case io.SeekEnd:
		next = f.object.size + offset
	}
	if next < 0 {
		return 0, errors.New("negative S3 seek offset")
	}
	// Retain blob.Reader's clamp-at-EOF behavior.
	next = min(next, f.object.size)
	f.offset = next
	return next, nil
}
func (f *s3ScanObjectFile) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	if f.stream != nil {
		return f.stream.Close()
	}
	return nil
}
func (f *s3ScanObjectFile) Stat() (fs.FileInfo, error) {
	if f.closed {
		return nil, fs.ErrClosed
	}
	return s3ScanObjectInfo{f.name, f.object.size, f.modTime}, nil
}

type s3ScanObjectInfo struct {
	name    string
	size    int64
	modTime time.Time
}

func (i s3ScanObjectInfo) Name() string       { return i.name }
func (i s3ScanObjectInfo) Size() int64        { return i.size }
func (i s3ScanObjectInfo) ModTime() time.Time { return i.modTime }
func (i s3ScanObjectInfo) Mode() fs.FileMode  { return fs.ModeIrregular }
func (i s3ScanObjectInfo) IsDir() bool        { return false }
func (i s3ScanObjectInfo) Sys() any           { return nil }
