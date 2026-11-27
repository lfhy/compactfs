# External process command identity guard

`ParseProcessCommand` now resolves an existing executable symlink before
accepting a fencing/provisioning argv. A path whose resolved basename is a
blocked shell or no-op (`sh`, `bash`, `dash`, `zsh`, `fish`, `cmd`,
`powershell`, `true`, `false`, or `echo`) is rejected just like the direct
basename. Missing executables remain accepted so configuration can refer to a
program installed before the command runs.

The regression creates a temporary symlink to the host `sh` and confirms the
command is rejected. This closes the local alias bypass in command parsing; it
does not provide executable-FD pinning against a later replacement, service
drain/fence evidence, cross-host, power-loss, or production rollout proof.
