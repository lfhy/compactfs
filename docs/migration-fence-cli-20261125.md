# `server migration-fence` operator CLI

2026-11-25：`cpfs server migration-fence` 为已认证的 Authority 迁移 fence 提供一个可审计的命令行入口。它只调用现有 Meta/Gateway control RPC，不拥有服务进程，也不把本机调用写成生产切换证明。

## 命令

```bash
cpfs server migration-fence fence \
  --cluster-config /path/to/admin.json \
  --fence-file /path/to/fence-request.json

cpfs server migration-fence status \
  --cluster-config /path/to/admin.json

cpfs server migration-fence clear \
  --cluster-config /path/to/admin.json \
  --migration-id <exact-migration-id>
```

`--server` 覆盖管理员身份文件中的 `meta_server`；省略时直接使用该字段。`--gw` 可显式选择 Gateway，命令会把不带 scheme 的地址规范化为 HTTP，并通过同一 `/v1/control` authenticated endpoint 发起请求。`--timeout` 默认两分钟，`--cluster-config` 是身份 JSON，不是应用 TOML；应用配置仍可用 `-c/--config` 指定。

`fence` 的 `--fence-file` 必须是大小不超过 64 KiB 的普通非 symlink 文件，内容必须是一个严格 JSON 对象 `{"fence":{...}}`。CLI 会拒绝未知字段、尾随值、重复字段和空/null 内容；服务端还会按当前 Authority stable cut、quorum barrier、native watermark 和 migration ID 做完整校验。`clear` 使用精确 migration ID，`status` 发送空对象；二者在 Files 已退休后仍可调用，因为服务端 handler 直接访问 Authority。

所有三个 action 都要求 `role=admin` 的离线身份，响应直接输出 `authority.MigrationAdminResult` JSON。凭据和原始带身份请求不应写入仓库或共享日志。

该 CLI 不停止 Meta/Auth/Data，不执行旧 writer fence，不复制或原子替换 native/Authority 目录，也不提供跨物理机网络、宿主掉电或正式 HashiCorp 生产切换资格。需要完整生命周期时，使用 operator-owned `server migration-rollout`，并在真实三节点环境保存外部 stop/fence/start/confirm/rollback 的原始 proof。
