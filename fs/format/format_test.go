package format

import (
	"errors"
	"fmt"
	"testing"
)

func TestVolumeRoundTrip(t *testing.T) {
	want, err := New(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	data, err := want.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	const golden = "43465346524d3031000200030000000000400000000000000000000000000000000000000000000000000000000000000000000000000008787868332d313238"
	if got := fmt.Sprintf("%x", data); got != golden {
		t.Fatalf("v2 record = %s, want %s", got, golden)
	}
	var got Volume
	if err := got.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	if !got.Equal(want) {
		t.Fatalf("format changed: got %+v, want %+v", got, want)
	}
}

func TestVolumeRejectsUnsupportedOrMalformedRecords(t *testing.T) {
	current, err := New(4096)
	if err != nil {
		t.Fatal(err)
	}
	data, err := current.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	corrupt := func(change func([]byte)) []byte {
		copy := append([]byte(nil), data...)
		change(copy)
		return copy
	}
	tests := []struct {
		name string
		data []byte
		err  error
	}{
		{name: "short", data: data[:headerBytes-1], err: ErrInvalidFormat},
		{name: "magic", data: corrupt(func(value []byte) { value[0] = 'X' }), err: ErrInvalidFormat},
		{name: "version", data: corrupt(func(value []byte) { value[magicBytes+1] = 3 }), err: ErrUnsupported},
		{name: "v1 short record", data: corrupt(func(value []byte) { value[magicBytes+1] = 1 })[:38], err: ErrUnsupported},
		{name: "registry", data: corrupt(func(value []byte) { value[magicBytes+3] = 4 }), err: ErrUnsupported},
		{name: "previous registry", data: corrupt(func(value []byte) { value[magicBytes+3] = 2 }), err: ErrUnsupported},
		{name: "chunk size", data: corrupt(func(value []byte) { clear(value[magicBytes+4 : magicBytes+12]) }), err: ErrInvalidFormat},
		{name: "features", data: corrupt(func(value []byte) { value[magicBytes+12] = 1 }), err: ErrUnsupported},
		{name: "hash length", data: corrupt(func(value []byte) { value[magicBytes+46] = 7 }), err: ErrInvalidFormat},
		{name: "hash", data: corrupt(func(value []byte) { value[len(value)-1] = 'X' }), err: ErrUnsupported},
		{name: "trailing", data: append(append([]byte(nil), data...), 0), err: ErrInvalidFormat},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var volume Volume
			if err := volume.UnmarshalBinary(test.data); !errors.Is(err, test.err) {
				t.Fatalf("error = %v, want %v", err, test.err)
			}
		})
	}
}

func TestNewRejectsInvalidChunkSizes(t *testing.T) {
	for _, size := range []int64{-1, 0, int64(maxChunkSize) + 1} {
		if _, err := New(size); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("chunk size %d: %v", size, err)
		}
	}
}

func TestVolumeCDCRoundTripAndBounds(t *testing.T) {
	volume, err := New(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	volume.Chunking, volume.ChunkMin, volume.ChunkAvg, volume.ChunkMax = "fastcdc", 128<<10, 512<<10, 2<<20
	data, err := volume.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var decoded Volume
	if err := decoded.UnmarshalBinary(data); err != nil || !decoded.Equal(volume) {
		t.Fatalf("CDC format roundtrip: %+v %v", decoded, err)
	}
	volume.ChunkMax = volume.ChunkSize + 1
	if err := volume.Validate(); err == nil {
		t.Fatal("CDC max exceeds window")
	}
}
