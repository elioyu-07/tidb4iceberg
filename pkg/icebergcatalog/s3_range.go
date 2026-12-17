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
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gocloud.dev/blob"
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
	output, err := getRange(ctx, key, offset, length, object.validator, "")
	if err != nil {
		var status interface{ HTTPStatusCode() int }
		if !errors.As(err, &status) || (status.HTTPStatusCode() != http.StatusPreconditionFailed &&
			status.HTTPStatusCode() != http.StatusNotFound) {
			return 0, err
		}
	}
	if err != nil || !object.matches(output) {
		if output != nil {
			_ = output.Body.Close()
		}
		if object.version == "" {
			return 0, errIcebergObjectChanged
		}
		// Try the current version first so ordinary reads only require
		// GetObject permission. Reopening an old version can require more.
		output, err = getRange(ctx, key, offset, length, object.validator, object.version)
		if err != nil {
			return 0, errIcebergObjectChanged
		}
		if !object.matches(output) {
			_ = output.Body.Close()
			return 0, errIcebergObjectChanged
		}
	}
	defer output.Body.Close()
	if aws.ToInt64(output.ContentLength) != length ||
		aws.ToString(output.ContentRange) != fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, object.size) {
		return 0, errors.New("Iceberg S3 range does not match the requested bytes")
	}
	n, err := io.ReadFull(output.Body, p[:length])
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}
