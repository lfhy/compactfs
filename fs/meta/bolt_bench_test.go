package meta

import (
	"context"
	"encoding/binary"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func BenchmarkBoltUpdateSequential(b *testing.B) {
	engine, err := OpenBolt(filepath.Join(b.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()
	value := make([]byte, 40)
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(index+1))
		if err := engine.Update(context.Background(), func(tx Tx) error {
			return tx.Put([]byte(entriesBucket), key, value)
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBoltUpdateParallel(b *testing.B) {
	engine, err := OpenBolt(filepath.Join(b.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()
	value := make([]byte, 40)
	var sequence atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := make([]byte, 8)
			binary.BigEndian.PutUint64(key, sequence.Add(1))
			if err := engine.Update(context.Background(), func(tx Tx) error {
				return tx.Put([]byte(entriesBucket), key, value)
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBoltUpdateAsync(b *testing.B) {
	engine, err := OpenBolt(filepath.Join(b.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()
	value := make([]byte, 40)
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(index+1))
		if err := engine.UpdateAsync(context.Background(), func(tx Tx) error {
			return tx.Put([]byte(entriesBucket), key, value)
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := engine.Sync(context.Background()); err != nil {
		b.Fatal(err)
	}
}
