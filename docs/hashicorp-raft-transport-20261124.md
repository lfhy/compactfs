# HashiCorp Raft 认证 transport（2026-11-24）

本步给 `utils/hashicorpraft` 增加可选的 mutual-TLS Raft 传输，并把每条连接绑定到
静态成员、cluster、group、generation、epoch 和 Authority incarnation。它解决“同成员集跨组仍有合法证书”
这一身份缺口，但仍没有把 HashiCorp 引擎接到生产 Meta/Auth。

## 接口

`Options.SecureTransport *SecureTransport`：

| 字段 | 含义 |
|---|---|
| `Certificate` | 本节点证书链（服务端与客户端复用同一张叶证书） |
| `RootCAs` | 校验对端链的根池（双向） |
| `ServerName` | 拨号时校验的 SAN（DNS 或 IP） |
| `PeerCertificates` | 每个静态成员 ID → 叶证书 DER 的 SHA-256 小写 hex |
| `HandshakeTimeout` | TLS + 身份交换的总期限，缺省 5s，上限 1m |

`nil` 时保留原有 loopback 明文 transport（现有开发/多进程测试路径）；一旦设置，
`Start` 只通过 `raft.NewNetworkTransportWithLogger` 使用认证 stream layer，没有
明文回退。`Open` 在监听前就校验：证书为空、根池为空、`ServerName` 为空、成员数与
指纹表不一致、本节点指纹不匹配、两个成员钉同一张证书，全部 `ErrTransportIdentity`。

## 连接建立顺序

```text
TCP connect
  -> TLS handshake (mutual, RequireAndVerifyClientCert, MinVersion TLS1.2)
  -> both sides write CPFS-RFT1 | len | canonical JSON hello
  -> both sides read peer hello
  -> verify format/version, cluster_id/group_id/generation/epoch/incarnation
  -> verify node_id is a static member, != self
  -> verify TLS VerifiedChains leaf SHA-256 == hello fingerprint == pinned fingerprint
  -> outbound: verify node_id == the member owning the dialed address
  -> clear deadlines, hand the stream to raft
```

hello 是固定 schema（未知字段拒绝、长度上限 4 KiB、尾随数据拒绝）。**先 TLS 后身份**：
证书链无效时在 TLS 阶段终止，证书有效但不属于本组时在身份阶段终止。服务端 `Accept`
对认证失败的连接只记录日志并丢弃，然后继续 accept；恶意连接不能停掉选主。

`AppendEntries`、`RequestVote`、`InstallSnapshot` 和 raft 连接池全部走同一个
`raft.StreamLayer`，没有旁路监听。

## 真实测试

`utils/hashicorpraft/transport_tls_test.go`（in-process，真实 socket/TLS）：

| 用例 | 结果 |
|---|---|
| 两个钉住的成员互拨 | 接受，服务端 `Accept` 成功 |
| 同一证书、hello 改成另一个 cluster id | `ErrTransportIdentity` |
| 同一证书、hello 改成另一个 group id | `ErrTransportIdentity` |
| 同一证书、hello 改成另一个 incarnation | `ErrTransportIdentity` |
| hello 声称非成员 `node-9` | `ErrTransportIdentity` |
| 冒用 `node-3` 但指纹不匹配 | `ErrTransportIdentity` |
| hello 指纹与 TLS 链不一致 | `ErrTransportIdentity` |
| 另一 CA 签发的合法叶证书 | TLS 阶段拒绝 |
| 明文 HTTP 探测 | 被丢弃，监听继续服务 |
| 负控：只把 cluster id 改回本地值，其余不变 | 接受 |

最后一行是负控：拒绝来自 cluster/group 绑定本身，而不是 TLS 或成员集合的副作用。

`utils/hashicorpraft/cluster_tls_linux_test.go`（Linux 真实子进程）：

- 三个独立进程、三个真实 TCP 监听、mutual TLS、`group=tls-process-group`、
  `generation=2`、`epoch=11`；选出 leader，提交两条命令，三节点状态一致。
- `SIGKILL` leader 后剩余两节点重新选主并提交第三条命令。
- 用**同一 CA 签发**、但不在静态成员表里的“intruder”证书和 foreign cluster id
  拨活集群：TLS 成功、身份校验拒绝、连接被丢弃。
- 两个 voter 使用同一 incarnation、第三个真实进程使用 foreign incarnation：前两者
  形成多数派并提交，第三个连接在 hello 阶段被拒绝。

执行结果：

```text
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -run 'TestSecureStream' -count=1 -v
ok  ...  1.024s

CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -run 'TestHashicorpRaftThreeProcessTLSFailover' -count=1 -v
ok  ...  0.933s

CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -count=1
ok  ...  4.299s

CGO_ENABLED=1 GOWORK=off go test -race ./utils/hashicorpraft -count=1
ok  ...  6.806s

CGO_ENABLED=0 GOWORK=off go test -p=2 -count=1 ./...
exit 0（54 ok / 10 no test files）

CGO_ENABLED=0 GOWORK=off go vet ./...
exit 0

CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
exit 0
```

## 边界

- 证书签发、CA、轮换、吊销都由部署负责；本包不生成也不持久化证书。项目现有
  cluster auth 是 HMAC/STS 控制面身份，不是 mTLS PKI，因此这里选择“外部提供
  TLS 身份 + 静态指纹钉住”，而不是在仓库里新造 CA。
- 没有接生产 Meta/Auth；生产仍是自维护 weighted Raft。
- 没有持久 migration manifest、动态成员变更、跨组迁移、证书轮换或吊销列表。
- 真实子进程只在本机 loopback；没有跨物理机、网络分区攻击、时钟攻击或物理掉电。
- 明文 transport 仅在 `SecureTransport == nil` 时存在；生产接线时应强制设置该项，
  但这一强制还没有在启动配置层实现。
