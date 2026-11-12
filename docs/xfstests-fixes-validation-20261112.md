# 2026-11-12：修复版双引擎上游重点回归

clean `f053efa9878bc1946dc18bef1acdac392dee634e` 的 25 项上游回归已在两种引擎上完整执行。合计 **30 PASS、4 FAIL、16 NOTRUN、0 HARNESS_ERROR**。四个失败记录来自同样的两项用例，仍需修复；本报告不表示所有兼容性问题已解决。

| 引擎 | PASS | FAIL | NOTRUN | HARNESS_ERROR |
| --- | ---: | ---: | ---: | ---: |
| Bbolt | 15 | 2 | 8 | 0 |
| Pebble | 15 | 2 | 8 | 0 |

这是[旧完整 generic 基线](xfstests-full-generic-20261112.md)后的独立选择，不是再次遍历 809 项。旧报告不改写。逐项结果、耗时、原始日志路径与 SHA 见[机器可读报告](xfstests-fixes-validation-20261112.json)。

## 源码、规模与清理

上游仍为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`，原脚本、预期结果和程序未修改。helper SHA256 为 `134e41e5ac2c34c555f13e724dd3c2ffd3816765345e192c2331f019bcf064d3`，包含整数范围、隐式洞截短、SEEK EOF、statfs I/O 粒度、xattr 能力应答和 Create/Open 策略修复。runner 正确声明 noatime，helper 的只读 Statfs 仅对 EINTR 有界重试。

每项预算从旧轮 120 秒增加到 600 秒。`TIME_FACTOR=LOAD_FACTOR=1`、`SOAK_DURATION` 为空；521/522 各保留一百万次操作，没有通过缩减工作量提前成功。每项独立 TEST/SCRATCH FUSE 卷，Local/raw、4 MiB chunk、backend fsync、无 staging/history；资源仍为自有 256 GiB 工作区、16 GiB/8 CPU cgroup。两个引擎顺序执行，启动前已确认旧完整轮结束、三个测试 leaf 为空且没有上游 check。

50 条记录均有成功的 guard before/after，`cleanup_safe`、`safe_to_continue` 均为 true，无残留测试 PID、mount 或 source。两个 bootstrap 的 exit1/completedfalse 反映上游仍有失败；其 errors 和 remaining_cgroup_procs 为空，协调器已完成两轮。不能将遍历完成记为全部通过。

## 已经通过的修复路径

两种引擎均通过 `075/091/112/127/209/263/285/340/345/354/521/522/564/759/760`。这包括此前的稀疏截短 panic、普通读写旧页、EOF seek 边界、超大范围拒绝，以及一部分 mmap/预分配压力路径。

| 用例 | Bbolt 秒 | Pebble 秒 | 规模 |
| --- | ---: | ---: | --- |
| 521 | 247.54 | 249.56 | 一百万次 direct fsx 操作 |
| 522 | 254.91 | 254.38 | 一百万次 buffered fsx 操作 |

这两项正常耗时超过旧 120 秒预算。通过结果同时依赖产品修复与足够的执行预算，不能把耗时或 PASS/FAIL 差异直接解释成吞吐加速比。

8 个 NOTRUN 的原因在两种引擎上一致：`003/192` 要求自动 atime，而产品明确 noatime；`020/037/062` 要求尚未实现的 user xattr；`457` 要求 reflink；`594` 要求内核 disk-quota 接口；`690` 要求实际块设备。457/594/690 此次均通过初始化并到达真实能力门禁，没有再记为 readiness HARNESS_ERROR。NOTRUN 不计作 PASS，也没有新增这些能力。

## 344/346 暴露的缓存边界

两种引擎的 `344/346` 都能在预算内完成，但上游仍判 FAIL。344 前两轮纯 mmap 无错误，后两轮加入 `-w` 后失败；346 的混合写路径同样失败。官方 holetest 的 thread0 在每页 `0x400` 偏移做 8 字节 pwrite，thread1 通过 MAP_SHARED 修改同页另一个偏移；线程 join 后映射验证读到 thread0 标记为零。

这说明强制 FOPEN_DIRECT_IO 与映射页的混合写路径尚有可见性缺口。它不是本轮测试工具超时，也不能单凭映射比较就断言持久后端内容丢失。此前小规模共享 mmap 通过没有覆盖这条并发边界；最终版本的 MAP_PRIVATE 同 inode 写入也有独立失败证据，见完整报告。

后续本地内核缓存策略的实验与产品实现必须分别验证：普通 I/O、真实 O_DIRECT、映射、写穿错误/配额、fsync、关闭及重开；同时保留远端认证门禁与共享 core 外部修改的可见性要求。新的策略和测试结果应以新源码身份发布，不能替换本报告的失败。
