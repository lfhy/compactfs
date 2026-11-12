# 写入范围的整数边界

core 在接受非空写入前，将目标 EOF 限制为 `math.MaxInt64 - ChunkSize`，与既有 truncate 上限一致。这给逻辑大小向 raw 窗口取整以及窗口结束位置的计算留出空间；范围判断先做减法，不计算可能溢出的 `offset + length`。这只是当前窗口表示的整数边界，不是接近 8 EiB 的文件容量、巨大稀疏 manifest 或吞吐验证。

完整 xfstests 的冻结版本 `e4d4c42` 在 `generic/564` 报告预期之外的删除 EIO，helper 关闭还报 `invalid file chunk update`。测试包含接近最大有符号偏移的 copy_file_range。旧 Write 只检查 `offset + length` 是否超出 MaxInt64；逻辑长度随后加 `ChunkSize - 1` 时仍可溢出，待写状态被接受，提交引用失败后影响后续删除和关闭。在 `a4751e4` 的独立回归中，bbolt/Pebble 都复现 `WriteAt([]byte("x"), MaxInt64-1)` 错误返回 `1, nil`。原完整轮报告保持不变。

共享 [write_range.go](../fs/core/write_range.go) 现在负责大小和写入范围检查：

| 请求 | 结果 |
| --- | --- |
| 非空写入的目标 EOF 超过上限 | 0 字节、EFBIG |
| 写入负 offset，包括空写 | 0 字节、EINVAL |
| 空写、非负 offset | 保留原 no-op，不扩大文件 |
| CreateFile 的初始 size 超过上限 | EFBIG，不创建 dentry 或修改配额 |
| CommitExternal 的 size 超过上限 | EFBIG，不先 flush、发布引用或记录 history |
| File/Access SetAttr 的 size 超过上限 | EFBIG，不先 flush 现有尾块 |

CreateFile 的负 size 继续返回 EINVAL；SetAttr 的负 size 继续返回 EFBIG；CommitExternal 的负 size 沿用非法 patch 校验。其他普通属性、外部版本比较和不可变引用完整性检查继续使用原有路径。

[Handle.Write](../fs/core/handle.go) 在选择普通写回、backend history 或 journal history 之前拒绝非法范围，相关直接入口也复用同一检查。拒绝不扩大 quota，不新建 stagedFile，不接管 raw buffer，不修改 pending/active/jobs、manifest 或 sticky error，也不追加历史记录、epoch 或 journal 字节。已有有效尾块保持原有 owner；后续合法写入、同步、关闭和删除可以继续。

FUSE 与应用内 Afero 通过共享 DataFile.WriteAt 到达该检查；Linux VFS 或 Afero 原有的 offset/权限校验可能先行拒绝请求。NBD/blk 仍先限制写入在已固定的卷窗口内，合法请求随后使用相同 DataFile；不把超出块卷的写入改成扩容。远端普通文件写入由服务端 core 验证，客户端直接数据上传后的 CommitExternal 也验证相同大小边界。没有新增 CLI/TOML 开关、协议、卷格式或持久化确认边界。

[write_range_test.go](../fs/core/write_range_test.go) 覆盖两原生引擎、staging 开关、backend/journal history、拒绝不创建 dentry/记录/写状态、已有 pending 内容不被 flush、quota、最大偏移运算、空写及正常重试后原卷重开与删除。最大合法位置只做整数运算验证，不分配超大 manifest。验证命令：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core \
  -run '^(TestWriteRange|TestFileSizeAdmission)' -count=1 -timeout=30s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core \
  -run '^(TestWriteRange|TestFileSizeAdmission)' -count=3 -timeout=60s
```

本补丁未运行上游 generic/564；修复后结果需要主流程冻结新的 helper 后单独复验，不能用单元测试替换原始失败或宣称完整 xfstests 通过。
