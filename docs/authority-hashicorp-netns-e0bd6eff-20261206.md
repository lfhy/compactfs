# Authority HashiCorp netns regression at e0bd6eff

The current source tree was rerun with the existing owned Linux network
namespace/veth harness after the started-rollback checkpoint fix:

```text
COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1
ok   github.com/lfhy/compactfs/fs/cluster/authority  1.408s

COMPACTFS_AUTHORITY_NETNS=1 CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestAuthorityHashiCorpNetNSMajorityIsolation$' -count=1
ok   github.com/lfhy/compactfs/fs/cluster/authority  3.624s
```

The harness owns its temporary namespaces, veth pairs and test directories;
the run did not use `/data1`. It covers same-host HashiCorp majority isolation,
replacement and recovery behavior. It is not cross-physical-host, power-loss,
operator drain/fence, production engine-switch, or formal performance evidence.
