package fuse

import (
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
)

// This benchmarks the interval wrapper only: no kernel, core or database I/O.
// A matched Go 1.26, single-CPU run measured the disabled interval about
// 2.7 ns slower after closure removal, while remaining allocation-free. These
// RAM/mock timings do not measure FUSE or metadata-engine throughput.
func BenchmarkExclusiveMetadataInterval(b *testing.B) {
	for _, mode := range []string{"disabled", "active-only", "one-fence", "two-deduplicated"} {
		b.Run(mode, func(b *testing.B) {
			var cache *exclusiveMetadataCache
			var ids []uint64
			if mode != "disabled" {
				cache = &exclusiveMetadataCache{notify: func(uint64, int64, int64) gofuse.Status { return gofuse.OK }}
			}
			switch mode {
			case "one-fence":
				ids = []uint64{1}
			case "two-deduplicated":
				ids = []uint64{1, 2, 1}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if status := benchmarkExclusiveInterval(cache, ids); status != gofuse.OK {
					b.Fatal(status)
				}
			}
			b.StopTimer()
			if cache != nil && cache.active != 0 {
				b.Fatal("mutation interval leaked")
			}
		})
	}
}

func BenchmarkExclusiveMetadataRawSetAttr(b *testing.B) {
	raw := newRawFileSystem(gofuse.NewDefaultRawFileSystem(), nil)
	raw.metadataCache = &exclusiveMetadataCache{setAttrFailureAtomic: true}
	in := &gofuse.SetAttrIn{}
	var out gofuse.AttrOut
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = raw.SetAttr(nil, in, &out)
	}
	b.StopTimer()
	if raw.metadataCache.active != 0 || out.Timeout() != 0 {
		b.Fatal("wrong interval or attr lease")
	}
}

func benchmarkExclusiveInterval(c *exclusiveMetadataCache, ids []uint64) gofuse.Status {
	status := c.begin(ids...)
	if status != gofuse.OK {
		return status
	}
	defer c.end()
	return gofuse.OK
}
