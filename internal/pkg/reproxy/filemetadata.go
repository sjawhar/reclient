// Copyright 2026 Google LLC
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

package reproxy

import (
	"errors"
	"path/filepath"
	"runtime"
	"sync/atomic"

	"github.com/bazelbuild/remote-apis-sdks/go/pkg/cache"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/filemetadata"
)

// Include at least two complete working sets of about 58,000 paths.
const fileMetadataCacheEntries = 128 * 1024

var errFileMetadataGenerationFull = errors.New("file metadata cache generation full")

type metadataGeneration struct {
	entries atomic.Uint64
	cache   cache.SingleFlight
}

type fileMetadataCache struct {
	limit      uint64
	generation atomic.Pointer[metadataGeneration]
	hits       atomic.Uint64
	misses     atomic.Uint64
}

// NewFileMetadataCache shares file metadata across actions without retaining every
// path from discarded execution roots. Hits in a full generation still reuse the
// cached digest; only a new lookup or update can replace that generation.
func NewFileMetadataCache() filemetadata.Cache {
	return fileMetadataCacheForPlatform(runtime.GOOS, fileMetadataCacheEntries)
}

func fileMetadataCacheForPlatform(goos string, limit uint64) filemetadata.Cache {
	if goos == "windows" {
		// Toolchain executability overrides on Windows exist only in this
		// cache; evicting one would recompute the wrong permission from disk.
		return filemetadata.NewSingleFlightCache()
	}
	return newFileMetadataCache(limit)
}

func newFileMetadataCache(limit uint64) *fileMetadataCache {
	c := &fileMetadataCache{limit: limit}
	c.generation.Store(&metadataGeneration{})
	return c
}

func (c *fileMetadataCache) Get(path string) *filemetadata.Metadata {
	abs, err := filepath.Abs(path)
	if err != nil {
		return &filemetadata.Metadata{Err: err}
	}
	for {
		generation := c.generation.Load()
		miss := false
		value, err := generation.cache.LoadOrStore(abs, func() (interface{}, error) {
			if generation.entries.Add(1) > c.limit {
				return nil, errFileMetadataGenerationFull
			}
			miss = true
			return filemetadata.Compute(abs), nil
		})
		if err == errFileMetadataGenerationFull {
			c.generation.CompareAndSwap(generation, &metadataGeneration{})
			continue
		}
		if miss {
			c.misses.Add(1)
		} else {
			c.hits.Add(1)
		}
		return value.(*filemetadata.Metadata)
	}
}

func (c *fileMetadataCache) Delete(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	c.generation.Load().cache.Delete(abs)
	return nil
}

func (c *fileMetadataCache) Update(path string, md *filemetadata.Metadata) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for {
		generation := c.generation.Load()
		// Counting replacements avoids a separate lookup on every update.
		if generation.entries.Add(1) <= c.limit {
			generation.cache.Store(abs, md)
			return nil
		}
		c.generation.CompareAndSwap(generation, &metadataGeneration{})
	}
}

func (c *fileMetadataCache) GetCacheHits() uint64   { return c.hits.Load() }
func (c *fileMetadataCache) GetCacheMisses() uint64 { return c.misses.Load() }
