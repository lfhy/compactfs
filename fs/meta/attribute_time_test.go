package meta

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// 在一个确定的时钟刻度内连续提交非空请求。禁止把“当前时钟没动”误当作属性无变化。
func TestAttributeSameTickRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opt := hardlinkMetadataOptions(t, EngineBolt)
		opt.SyncPolicy = SyncNever
		engine, ns := openHardlinkMetadata(t, opt)
		entry := createHardlinkEntry(t, ns, 1, "stamp", KindFile)
		mode := entry.Mode
		for i := 0; i < 16; i++ {
			start := time.Now().UTC()
			got, err := ns.UpdateAttributes(t.Context(), entry.Inode, AttributeUpdate{Mode: &mode})
			if err != nil {
				t.Fatal(err)
			}
			if !got.ChangeTime.After(entry.ChangeTime) {
				t.Fatalf("request %d ctime %v did not advance from %v", i, got.ChangeTime, entry.ChangeTime)
			}
			if got.ChangeTime.Before(start) || got.ChangeTime.After(time.Now().UTC()) {
				t.Fatal("attribute time came from outside this request")
			}
			if !got.ModTime.Equal(entry.ModTime) || !got.AccessTime.Equal(entry.AccessTime) {
				t.Fatal("data timestamps changed")
			}
			before := got
			got, err = ns.UpdateAttributes(t.Context(), entry.Inode, AttributeUpdate{})
			if err != nil || !got.ChangeTime.Equal(before.ChangeTime) {
				t.Fatalf("empty update: %v", err)
			}
			entry = got
		}
		// 遇到取消不能发布未落地的时间戳，也不能耗尽同一 Namespace 的下一次写入。
		canceled, stop := context.WithCancel(t.Context())
		stop()
		if _, err := ns.UpdateAttributes(canceled, entry.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
		current, err := ns.Get(entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		assertEntryTimes(t, current, entry)
		next, err := ns.UpdateAttributes(t.Context(), entry.Inode, AttributeUpdate{UID: &entry.UID})
		if err != nil || !next.ChangeTime.After(entry.ChangeTime) {
			t.Fatalf("retry after cancellation: %v", err)
		}
		entry = next
		if err := engine.(Syncer).Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		ns2, err := OpenNamespace(t.Context(), engine)
		if err != nil {
			t.Fatal(err)
		}
		saved, err := ns2.Get(entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		assertEntryTimes(t, saved, entry)
		// 恢复使用日志中的原始时刻，不能套用属性刷新的顺序规则。
		past := time.Unix(-42, 372).UTC()
		replay := ns2.ReplayWriteStamp(past, past)
		if !replay.ChangeTime.Equal(past) || !replay.ModTime.Equal(past) {
			t.Fatal("replay changed recorded time")
		}
	})
}
