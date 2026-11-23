# `5098761` 多 Writer evidence 中断记录

本次运行是 **INCOMPLETE，不是性能验收 PASS**。原始目录 `/srv/compactfs-xfs/disk4/cpfs-evidence-5098761-ymLsGdjX/` 保留，不覆盖、不重建缺失报告。基准使用 clean `5098761d65d929f70847e678e1f18189a86ea030`、tree `c42f5e7dbac3bb3e8099293d0e4132b4bc860351`；保留的产品 ELF SHA-256 为 `c4c13fca2964527aca78e78246ec152ea767d5f029c609ab7ee0463e8de0e46a`。数据文件 payload 为 4096 B，append payload 为 1024 B；100,000 指文件对象/操作规模，不是文件字节数。测试是同一宿主 loopback 多进程，而非跨物理机性能。

## 失败原因与处置

该版 producer 的 correctness disjoint-ranges 和 snapshot stage 没有 `setup_only` 字段，而 `report()` 在生成 `stage_payload_arguments` 时直接用下标读取。旧 run 已执行 correctness stage，因此无论后续成功、失败还是进入 fallback，报告构造都会抛出 `KeyError: 'setup_only'`。这是事先对实际 `5098761` 源码与真实 stage 形状核验出的报告缺陷，不是推断产品文件操作失败。修复前的独立 tempfile 负控复现了成功、失败和 fallback 路径的 KeyError。

2026-11-23 22:11:47 CST，确认该 run 不可能产出正式三件套后，使用 pidfd 核验 supervisor PID、starttime、父进程组、脚本/运行路径和日志 FD，仅对该自有 supervisor 发送 SIGINT，未向进程组发送信号。退出日志确认 `KeyError`；`report.json`、summary 和 manifest 均不存在。原日志为 25,207 字节，SHA-256 `c389562b213e8e85cfc014e5a017fe922115cc57150b1b869665c6d27380f797`。该日志及工作目录可能含本次隔离身份信息，不应随意公开。

独立只读采样确认：发信号前记录的 supervisor、8 个服务节点和 8 个当时 worker 的 PID/starttime 均已不存在，对应进程组成员为零；日志识别的 8 个 loopback 端口均无 LISTEN。检查当前可见进程的 cwd/exe/root/主任务 fd 与 18 个可见 mount namespace，未发现该 run 根引用。检查不覆盖所有历史 worker 身份、其他网络 namespace 或可能独立 fd 表的非主线程，也不能替代未生成的 producer cleanup 报告。隔离 mesh key 曾出现在工具输出中，不能再打印；上述采样只证明当时观察到的服务和端口停止。

运行期间有低优先级 Go/Python 定向测试与之重叠；因此即使部分日志中的动作完成，也不是严格资源隔离的结果，更不能外推到当前提交。原报告中保存在内存的阶段资源、完整 RF3 相关记录和 cleanup 不能由摘要日志完整恢复，不制作伪造或自称原 producer 的报告。

## 修复与后续

当前修复令两个 special stage 显式标为 `setup_only=false`，报告投影对历史缺省形状按已有 coverage 规则视为 measured；它不会修改已经结束的旧 run。静态测试在隔离临时目录使用真实 stage 构造器，验证 success、后续失败和 fallback 的 report/summary/manifest 落盘及 SHA 链；受控测试中的子进程结果为替身，不是多进程性能或持久化证据。

`PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark-multiwriter_test.py` 37/37 PASS。另在该隔离 clone（Go 产品代码与 `bac8bc9` 一致、harness 带候选修复）执行 `CGO_ENABLED=0 GOWORK=off go test -p=2 ./...`、`go vet -p=1 ./...` 与 `go build -trimpath` 均 PASS；整仓测试的短 TMPDIR 通过私有 mount namespace bind 到 disk4，测试后已卸载。这些是本次修复的验证，不替代下述正式 evidence。

随后在 `/srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/` 的独立 clone 实际执行 `--profile smoke --build-binary --allow-dirty-source`：产品来源为 `bac8bc9a747c552f5f28a3eda4fffa0d26461dd1`，harness 是尚未提交的本修复，执行与仓库候选脚本 SHA-256 均为 `daa4750916d977d5fffeebb41dfe237eebd8f43ac9bd44f3292855b1319e1776`。测试使用单宿主 Gateway、Auth、三 Meta 和三 RF3 Data 独立进程，固定 1000 文件与 smoke 自带 64 KiB 读写载荷，并与本机其他低优先级开发测试共享宿主。33 个 stage 完成，correctness-ranges 32/32、snapshot 1/1，两个 stage 均为 `setup_only=false`；producer 报告 `success=true`，248 个 owned 进程在 producer cleanup 中无剩余。独立检查 8 个节点 PID/starttime 已不匹配存活进程、8 个所记录端口无 LISTEN；不以这次采样证明所有其他 namespace 的状态。

该 smoke 的 report SHA-256 `8cc1ffdbb4ded406112b29075c92e18b764892d2c96613f7b68b12672d7d8e64`、summary `dd5f53e38cd8716fc62450ce7926133b604fe7e656a739883c0340027033328a`、manifest `37932bf271cc27f8ac132f3cc57340ebc922a104fa3e766d2212712ca344a392`，两级 SHA 链相符。它证明包含本候选修复的实际 runner 可以生成三件套，而非旧 evidence 恢复；`source_clean=false`、不同规模、共享宿主和部分并行测试使它不能作为 clean HEAD 正式性能/最终验收。原始报告及凭据保留在隔离目录，不写入仓库。

复现使用独立新建目录和已检出的产品源，不能复用或覆盖上述证据目标。实际执行的关键参数为：

```bash
python3 -B scripts/benchmark-multiwriter.py \
  --source-root /srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/source \
  --binary /srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/bin/compactfs \
  --build-binary --allow-dirty-source --profile smoke \
  --work-root /srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/work \
  --report /srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/evidence/report.json \
  --summary-report /srv/compactfs-xfs/disk4/cpfs-report-smoke-uIG5BP/evidence/summary.json \
  --stage-timeout 300 --max-total-hours 0.5 --min-free-gib 100
```

外层执行限制在 CPU80–87、`GOMAXPROCS=4`、`nice -n 10`、idle I/O；producer 自行以 `CGO_ENABLED=0 GOWORK=off` 构建。命令记录的路径仅为本次证据身份，不得重用现有目标来重新执行。

正式验收仍需以干净新提交、新隔离目录和明确的对象数/载荷重新运行，并独立检查报告、原始测量、来源、故障覆盖及清理。不能把旧 run 的局部阶段、测试替身或其他提交的百万文件结果拼接为同一次当前版本 PASS。
