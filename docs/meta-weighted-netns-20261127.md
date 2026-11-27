# Weighted Meta network namespace gate (2026-11-27)

`cmd/server/meta_weighted_network_netns_linux_test.go` starts the product
binary with three weighted Meta voters and three Data processes. The Meta
voters run in owned Linux network namespaces connected by a bridge and veths;
Data uses the existing gateway address so the test exercises the product
control path without touching user data.

The run passed in 27.72 seconds with `CGO_ENABLED=0`, using an isolated
working directory under `/srv/compactfs-xfs/disk4`:

- one follower veth down: the remaining majority committed a file and the
  follower caught up after restoration;
- both followers down: the isolated leader lost Active and rejected a create;
- the old leader was SIGKILLed while isolated, a replacement committed a new
  file, and the restarted old node caught up before the files were read back.

This is real same-host Linux process and veth isolation. It does not qualify
cross-physical-host networking, physical power loss, or a production default
engine switch.
