# HashiCorp fresh-seed rollback CLI (2026-11-30)

`server migration-authority-seed rollback` 现在把 fresh initializing seed 的 quarantine API 暴露给 operator。它读取 canonical target manifest、seed inventory 和 NodeID→state-directory map，逐成员验证初始化 marker/identity/digest 后将 state directory rename 到 quarantine；部分 rename 后重试是幂等的，状态不会删除。

命令不启动 Raft、不发布 conversion receipt/target evidence，也不接受 completed target inventory 作为 seed inventory。典型调用：

```bash
cpfs server migration-authority-seed rollback \
  --target-manifest /path/target.json \
  --destination-state-dirs /path/member-state-dirs.json \
  --inventory /path/seed-inventory.json \
  --quarantine /path/seed-rollback-quarantine
```

`cmd/server` 的 normal/race CLI 回归覆盖 prepare、缺 membership fail-closed、rollback 参数 gate、真实 seed rollback 和 quarantine readback；数据只写隔离临时目录，不涉及 `/data1`、服务停止、跨机或掉电结论。first-start restore/activation finalize 仍是后续独立工作。
