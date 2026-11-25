# Multi-Writer pprof 诊断（2026-11-25）

本次只做热点定位，不是吞吐资格测试，也没有改动确认即持久边界。运行绑定
`e50fd9d`，使用 `CGO_ENABLED=0 GOWORK=off go build -trimpath` 生成的
`bin/compactfs`（SHA-256 `a2ec35a8bc25f2456dc9d35215e581eed3a42f0588cea4983c504cc9eb162a3c`），
在 `/srv/compactfs-xfs/disk4/compactfs-pprof-8xyp8o6b` 运行
`scripts/profile-multiwriter.py --profile smoke --targets leader
--cpu-trigger first-data-write --cpu-seconds 10`。这是单宿主 loopback 的 1 Gateway、1 Auth、
3 Meta、3 RF3 Data 和独立 writer；工作目录没有使用 `/data1`。

runner 报告 `success=true`，33 个 smoke 阶段、0 failure，12/12 个 profile 完整，
`still_running_owned=[]`。原始文件保留在隔离目录：

- `benchmark-report.json` SHA-256 `7616e1db7d6d227a2431ec74df1ab8145ac7250f2eb08801961c55e57cb130c7`
- `benchmark-summary.json` SHA-256 `3c219a43cbe9b7909fd052e7d568fee4ad8aecbce9eb9a06f86327cbf6ca789d`
- `manifest.json` SHA-256 `d81b289e7e88791f64e168f62a22ff746376a563180c79e8fb23b6b45cf768da`

`go tool pprof` 的主要观察如下，百分比是采样占比：

- Data leader 的 670 ms 样本中，`internal/runtime/syscall/linux.Syscall6` 为 44.78%；
  `Local.PutImmutable` 累计到 `os.File.Sync` 约 19.40%；`VerifyCredentials` 累计约 11.94%。
- Meta leader 的 12.84 s 聚合样本中，`Syscall6` 为 9.74%；JSON 解码调用链累计约 13%；
  weighted Raft/bbolt `Update`/`View` 调用链累计约 10%；GC/调度样本占比较高，不能据此归因于单一锁。

这些样本确认数据路径的同步系统调用和每操作 Meta/Raft/bbolt/RPC 成本仍是优化候选，
没有证明任何端到端吞吐提升或回退。Data 的 `fsync` 属于当前 durability 边界，不能为吞吐
删除；group commit、批量 JSON/Raft 提交或 credential 缓存都必须分别证明 fencing、native
watermark、RF3 和确认即持久语义后才能实现。
