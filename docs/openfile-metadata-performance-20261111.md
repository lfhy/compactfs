# SDK 打开文件不复制 chunk 列表

`core.OpenFile` 原先通过 `Namespace.Lookup` 取得完整 manifest，随后只使用 inode 和 kind 调用 `Open`。打开大文件会产生随 chunk 数量增长的复制；本步改为已有的 `LookupAttr`。打开引用、共享 Handle、路径解析和关闭/同步语义保持原样，首次真正读写数据时仍按需要加载引用。

该路径供 SDK/Afero 使用。FUSE 的 `OpenData(inode)` 已不经过这次复制，不能将本表结果解释成 FUSE open 的同等提升。

## 独立 A/B

[原始摘要](openfile-metadata-performance-20261111.json)保存同一 probe 的 SHA、前后源报告路径/摘要、全部引用与别名校验。独立工作树基于 `738a4f5`，只替换这一次查询。固定 raw 4 MiB，Memory Engine/Memory backend，引用为虚拟元数据，不读写 payload；三轮交替顺序，每轮每种路径 1,000 次，65,536 引用案例 40 次。

| 引用数 | 原 OpenFile 中位数 | 修改后真实 OpenFile | 原分配 | 修改后分配 |
| --- | --- | --- | --- | --- |
| 0 | 497 ns | 524 ns | 336 B/op | 336 B/op |
| 1,024 | 29.35 µs | 512 ns | 82,256 B/op | 336 B/op |
| 65,536 | 3.609 ms | 889 ns | 5,243,216 B/op | 336 B/op |

额外分配恰为每个引用 80B，来自当前 Go Ref 的 manifest 切片复制。本步去掉这次复制；小文件的微小差异不作收益判断。共享主机短测不是持续性能、磁盘吞吐或业务总耗时。

全部 refs、inode 属性和 Nlink 校验不变；两个名字指向同一共享 Handle，释放一者不影响另一者 Stat；backend get/put 与队列任务均为零。core/Afero 原有测试、race 与 vet 通过。

新增 benchmark 在计时外建立数据并完整校验，计时只包含真实 OpenFile/Release，可在主分支复现：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core -run '^$' \
  -bench '^BenchmarkOpenFileManifest$' -benchmem -benchtime=100x -count=3 -cpu=1
```

主分支已经先合入[提交等待与 RAM 查询解耦](metadata-reader-progress-20261111.md)，本步仍独立提交，避免把两个改动合并成一个收益数字。
