# HashiCorp target runtime preflight（2026-11-29）

`StartHashiCorpRaft` 现在在打开目标运行时前复核已发布的
`hashicorp-target.json` 与当前 `Config`。检查覆盖 cluster/group/generation/epoch、静态
NodeID→Raft address 集合，以及本地 NodeID 对应的 Advertise、PeerNodeID、incarnation 和
epoch；若配置了 TLS pin，也校验每个静态成员的证书 pin（包括远端成员）。任一差异返回 `ErrMigrationMismatch`。

这一步把“inventory/manifest 已通过、真正启动才发现配置不一致”的晚失败提前到只读
preflight。它不改 target manifest 或持久身份，不把共享 `PeerNodeID=raft:<GroupID>` 改成
逐成员值，也不生成/转换 WAL、bootstrap、snapshot 或 native state。多成员离线迁移因此仍
受现有 WAL/native executor 与 PeerNodeID 版本化契约阻塞。

验证：`fs/cluster/authority` 普通测试 44.475s、race 测试 55.684s；新增 matching
runtime 与 group/generation/member/address/advertise/PeerNodeID/incarnation/member-set
负控继续保留，并新增远端证书 pin 负控。卷格式、Raft wire、quorum、Sync、Apply 和确认边界未改变；
这只是本机启动前 fail-closed 校验，不是跨机或掉电证据。
