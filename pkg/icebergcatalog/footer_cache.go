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
	"slices"
	"sync"
)

const (
	maxFooterCacheEntry   = 256 << 10
	maxFooterCacheBytes   = 16 << 20
	maxFooterCacheEntries = 1024
)

// A hit is possible only after a newly authorized, successful S3 open
// reveals the same opaque object validator. No credentials, readers or
// data pages are cached. Missing validators and local files bypass it.
type parquetFooterKey struct {
	scope, endpoint, location, validator, version string
	size, offset                                  int64
	length                                        int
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
	if len(content) == 0 || len(content) != key.length || len(content) > maxFooterCacheEntry || key.validator == "" {
		return
	}
	charge := len(content) + len(key.scope) + len(key.endpoint) + len(key.location) + len(key.validator) + len(key.version) + 256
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
