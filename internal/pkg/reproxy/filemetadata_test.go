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
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bazelbuild/remote-apis-sdks/go/pkg/digest"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/filemetadata"
)

func TestFileMetadataCacheReleasesOldPaths(t *testing.T) {
	root := t.TempDir()
	a := filepath.Join(root, "a")
	write := func(t *testing.T, name, data string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	get := func(t *testing.T, c filemetadata.Cache, name, content string) {
		t.Helper()
		md := c.Get(name)
		if want := digest.NewFromBlob([]byte(content)); md.Err != nil || md.Digest != want {
			t.Fatalf("%s: got %+v, want digest %s", name, md, want)
		}
	}

	for _, byUpdate := range []bool{false, true} {
		name := "lookup"
		if byUpdate {
			name = "update"
		}
		t.Run(name, func(t *testing.T) {
			c := newFileMetadataCache(2)
			b, next := filepath.Join(root, "b"), filepath.Join(root, "next")
			write(t, a, "first")
			write(t, b, "second")
			write(t, next, "third")
			get(t, c, a, "first")
			get(t, c, b, "second")
			write(t, a, "changed")
			get(t, c, a, "first")
			if byUpdate {
				if err := c.Update(next, &filemetadata.Metadata{Digest: digest.NewFromBlob([]byte("known"))}); err != nil {
					t.Fatal(err)
				}
				get(t, c, next, "known")
				if err := c.Delete(next); err != nil {
					t.Fatal(err)
				}
			} else {
				get(t, c, next, "third")
			}
			get(t, c, a, "changed")
			if byUpdate {
				get(t, c, next, "third")
			}
		})
	}
}

func TestFileMetadataCacheReusesHotRoot(t *testing.T) {
	const goroutines = 32
	const content = "toolchain input"
	c := newFileMetadataCache(1)
	tool := filepath.Join(t.TempDir(), "tool")
	if err := os.WriteFile(tool, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	want := digest.NewFromBlob([]byte(content))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			<-start
			if md := c.Get(tool); md.Err != nil || md.Digest != want {
				t.Errorf("Get(%q) = %+v, want digest %s", tool, md, want)
			}
		})
	}
	close(start)
	wg.Wait()
	if got := c.GetCacheMisses(); got != 1 {
		t.Errorf("digest computations = %d, want one for %d concurrent lookups", got, goroutines)
	}
	if got := c.GetCacheHits(); got != goroutines-1 {
		t.Errorf("cache hits = %d, want %d", got, goroutines-1)
	}
}

func TestWindowsFileMetadataPreservesExecutableOverride(t *testing.T) {
	root := t.TempDir()
	tool := filepath.Join(root, "tool")
	if err := os.WriteFile(tool, []byte("toolchain binary"), 0644); err != nil {
		t.Fatal(err)
	}
	c := fileMetadataCacheForPlatform("windows", 2)
	md := c.Get(tool)
	if md.Err != nil || md.IsExecutable {
		t.Fatalf("expected non-executable tool on disk, got %+v", md)
	}
	mdOverride := *md
	mdOverride.IsExecutable = true
	if err := c.Update(tool, &mdOverride); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, name := range []string{tool, filepath.Join(root, "other-one"), filepath.Join(root, "other-two")} {
			if err := c.Delete(name); err != nil {
				t.Error(err)
			}
		}
	})

	c.Get(filepath.Join(root, "other-one"))
	c.Get(filepath.Join(root, "other-two"))
	if got := c.Get(tool); got.Err != nil || !got.IsExecutable || got.Digest != md.Digest {
		t.Fatalf("cached executable override lost after new paths: %+v", got)
	}
}
