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
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	maxFooterCacheEntry   = 256 << 10
	maxFooterCacheBytes   = 16 << 20
	maxFooterCacheEntries = 1024
)

var errIcebergObjectChanged = errors.New("Iceberg data object changed during the scan")

type s3ObjectIdentity struct {
	validator string
	version   string
	size      int64
}

func (id s3ObjectIdentity) matches(output *s3.GetObjectOutput) bool {
	return aws.ToString(output.ETag) == id.validator &&
		(id.version == "" || aws.ToString(output.VersionId) == id.version)
}

// A hit requires a fresh authorized S3 open with the same object identity.
// Range reads on that handle must use the same identity, including data pages.
type parquetFooterKey struct {
	scope, endpoint, location string
	object                    s3ObjectIdentity
	offset                    int64
	length                    int
}

type getS3Object func(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)

func readPinnedS3Range(ctx context.Context, getObject getS3Object, bucket, key string, object s3ObjectIdentity, p []byte, offset int64) (int, error) {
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
	byteRange := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	input := &s3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: aws.String(object.validator),
		Range: aws.String(byteRange),
	}
	output, err := getObject(ctx, input)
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
		// Use GetObject on the current version in the common case. If the
		// object changed, an authorized reader can still fetch the old version.
		input.VersionId = aws.String(object.version)
		output, err = getObject(ctx, input)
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

type cachedFooterRange struct {
	key     parquetFooterKey
	content []byte
	charge  int
}

type parquetFooterCache struct {
	mu                   sync.Mutex
	bytes                int
	maxBytes, maxEntries int
	entries              map[parquetFooterKey]*list.Element
	order                list.List
}

var parquetFooters = parquetFooterCache{maxBytes: maxFooterCacheBytes, maxEntries: maxFooterCacheEntries}

func (c *parquetFooterCache) get(key parquetFooterKey) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(entry)
	// Content is immutable after insertion. Callers only copy from it.
	return entry.Value.(cachedFooterRange).content, true
}

func (c *parquetFooterCache) put(key parquetFooterKey, content []byte) {
	if len(content) == 0 || len(content) != key.length || len(content) > maxFooterCacheEntry || key.object.validator == "" {
		return
	}
	charge := len(content) + len(key.scope) + len(key.endpoint) + len(key.location) + len(key.object.validator) + len(key.object.version) + 256
	if charge > c.maxBytes || c.maxEntries <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[parquetFooterKey]*list.Element)
	}
	if existing := c.entries[key]; existing != nil {
		c.order.MoveToFront(existing)
		return
	}
	for len(c.entries) >= c.maxEntries || c.bytes+charge > c.maxBytes {
		last := c.order.Back()
		value := last.Value.(cachedFooterRange)
		delete(c.entries, value.key)
		c.order.Remove(last)
		c.bytes -= value.charge
	}
	c.entries[key] = c.order.PushFront(cachedFooterRange{key, slices.Clone(content), charge})
	c.bytes += charge
}
