# Gateway raw/gzip/zstd 三 codec 回归（d23299d）

日期：2026-11-23。本文记录绑定干净提交 `d23299db2aac4ce5cebd20105949d1739e25eb1b` 的纯 Go 产品二进制在一次隔离 worktree 中的三次真实三网关运行；每次只启用一个 codec，不把功能 PASS 外推为吞吐或物理故障证据。

## 结论

从 `/srv/compactfs-xfs/disk4/cpfs-src-d23299d` 构建的二进制：

- SHA-256：`4a1ac19144dcca790aca1d2bd99e1a00d6f169941809910d0c139dc54b110959`
- BLAKE2b：`a2789cdcfa0f99823cd24a6d530bf3176b51d75da4b455c455cf60369a816c656dce0b3e4b9d1d46b5cdba6322f0d9fb5fda440c38a5e889521ff3d26ef80064`
- receipt 中的 `binary_blake2b` 与本地二进制一致。

三次命令均使用 4 MiB 确定性可压缩 payload，真实启动三 Gateway、独立 Auth、Meta、三个 RF3 Data、两个 FUSE 挂载，并按 4 KiB 窗口写入：

```bash
python3 -B scripts/verify-gateway-cluster.py \
  --binary /srv/compactfs-xfs/disk4/cpfs-src-d23299d/bin/compactfs \
  --work-root /srv/compactfs-xfs/disk4/cpfs-gateway-work-d23299d-<codec> \
  --mib 4 --codec <codec> --compressible \
  --report /srv/compactfs-xfs/disk4/cpfs-gateway-evidence-d23299d/<codec>.json
```

| codec | 结果 | checks | 每 Data payload bytes | 每 Data objects | report SHA-256 | run.log SHA-256 |
|---|---|---:|---:|---:|---|---|
| raw | PASS | 8 | 8,388,430 | 9 | `c9fc057dccab3692464ecb565eb8c52b1c31457f85877680459b95d923a0d8d8` | `29369a53a578ac0549c3bb5d15582c0da9de64d7e24fc850a30bfe806c3342bd` |
| gzip | PASS | 8 | 48,690 | 9 | `857cf744c0c65e2979b4ed2a63b4a9bc9ef7ec4a47189ffb4a3f49de47a60415` | `defb1516e8aaaadcde6e767995c71984e64b51458ea0bc4eabdc0ef039d84cbb` |
| zstd | PASS | 8 | 35,916 | 9 | `a973265ed2c2d198100932fcd63b07caf9e5addea58f2d080ae6dd1c03df0d84` | `2f79f00f4e178189da70c5102e4bb67b7f682ca6d3e77ccffe48343d8d7ea709` |

三份 report 均 `success=true`、`cleanup_error=null`；每份 `dedup.before_duplicate`、`after_duplicate`、`after_unlink` 三组三个 RF3 Data 的 objects/bytes 完全相同。raw 没有逻辑字节缩减，gzip 与 zstd 的每个 Data payload 总量均小于 4 MiB 逻辑正文。运行后没有本 runner 的 mount 或进程残留。

## 实际覆盖

- 三次运行都验证三网关 peer 持久化、单成员 Auth/Meta 的物理 replica ID、由 owner gateway 物理 Meta 路由引导的三个 Data。
- 两个 FUSE 客户端使用全局 `-gw` 直写和跨网关代理读，RF3/backend fsync 后正文一致。
- 同一 4 MiB payload 由两个 FUSE 客户端写到不同文件；第二次写没有增加三个物理 Data 的 payload objects/bytes，删除首个引用后另一挂载仍完整读回。
- SIGKILL 独立 Auth 后，新连接及已有认证 FUSE 会话的新 STS 均失败；用同一 Auth 状态重开后 RF3 写读恢复。
- SIGKILL gateway C 后，从持久 `gateway-PORT.toml` 恢复 peers、重启服务，新 FUSE 客户端可读。
- codec 专属检查实际确认 raw 全量落盘、gzip/zstd 压缩落盘；三次都读取完整正文。

## 环境

- 主机：`pve30.ihep.ac.cn`
- 内核：`6.12.0-211.73.1.el10_2.x86_64`
- 架构：`x86_64`
- Go 构建：`CGO_ENABLED=0 GOWORK=off go build -trimpath`
- 源码 worktree：`/srv/compactfs-xfs/disk4/cpfs-src-d23299d`
- 原始证据：`/srv/compactfs-xfs/disk4/cpfs-gateway-evidence-d23299d/`
- 三工作目录：`/srv/compactfs-xfs/disk4/cpfs-gateway-work-d23299d-{raw,gzip,zstd}`

## 边界

- 三次是单机 loopback 上的真实多进程、多逻辑节点功能回归，不是跨物理机吞吐或网络时延证据。
- payload 只取 4 MiB；没有覆盖大文件、不同压缩比分布、CPU 哈希峰值或长期并发。
- Auth/gateway 故障只覆盖本脚本声明的 SIGKILL 与持久重启路径，不覆盖物理掉电、torn write 或任意网络分区。
- 本结果不替代 RAID/EC、NBD、VM 硬复位、块层 fsync 故障注入或当前 HEAD 1M 上限运行。
