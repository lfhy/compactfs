package files

import "testing"

func TestWriteBodyPoolReusesBoundedBuffers(t *testing.T) {
	p := newWriteBodyPool(true, 64, 4096)
	first, err := p.acquire(1024)
	if err != nil {
		t.Fatal(err)
	}
	first[0], first[len(first)-1] = 1, 2
	p.release(first)
	second, err := p.acquire(1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1024 || &first[0] != &second[0] {
		t.Fatal("write body buffer was not reused")
	}
	p.release(second)
	borrowed := make([][]byte, 64)
	for i := range borrowed {
		body, err := p.acquire(2048)
		if err != nil {
			t.Fatal(err)
		}
		borrowed[i] = body
	}
	for _, body := range borrowed {
		p.release(body)
	}
	if got, want := len(p.buffers), maxWriteBodyPoolBuffers; got != want {
		t.Fatalf("pool size=%d want=%d", got, want)
	}
}

func TestWriteBodyPoolRejectsInvalidSize(t *testing.T) {
	p := newWriteBodyPool(true, 2, 1024)
	for _, size := range []int64{-1, 1025} {
		if _, err := p.acquire(size); err == nil {
			t.Fatalf("acquire(%d) unexpectedly succeeded", size)
		}
	}
	body, err := p.acquire(0)
	if err != nil || len(body) != 0 {
		t.Fatalf("zero-size acquire: len=%d err=%v", len(body), err)
	}
}
