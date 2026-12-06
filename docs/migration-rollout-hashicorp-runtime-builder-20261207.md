# Explicit HashiCorp started rollback runtime builder

`NewHashiCorpStartedRollbackRuntimeExecutor` assembles the started rollback executor from explicit Authority and per-member target runtime inputs. It validates HTTP(S) origins, RPC credentials, exact target members, completion/intent/state directories, stop requests and cancel/wait hooks before any RPC dial. The target set retains accepted→stopped→all-member inventory ordering and the Authority callbacks bind one immutable operation tuple.

The builder does not infer endpoints or process hooks from state directories, and it does not implement OwnerProof, quarantine, service shutdown, or a server CLI entry. Those callbacks remain explicit and fail closed when missing. The tests use isolated disk4 fixture directories and validate a three-member assembly plus invalid endpoint/member/hook refusals; this is same-host builder evidence only, not cross-host, power-loss or production qualification.
