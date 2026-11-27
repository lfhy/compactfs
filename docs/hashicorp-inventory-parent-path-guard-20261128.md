# HashiCorp inventory parent-path guard

2026-11-28 inventory load and publish now normalize the path and reject every
existing final or ancestor symlink before opening, creating a parent, writing a
temporary file, or linking the durable inventory. Transfer preflight uses the
same guard, so a destination inventory under a redirected parent fails before
member-state materialization begins.

The Linux regression points an inventory path through a symlinked parent and
verifies both read and no-replace publish fail closed without creating a file in
the symlink target. This is local operator-input hardening only. It does not
lock a running member directory and does not replace the required stop/fence,
cross-host, or power-loss migration boundary.
