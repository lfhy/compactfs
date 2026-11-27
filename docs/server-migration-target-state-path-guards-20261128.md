# Server target-state map path guards

The server-side `loadHashiCorpTargetStateDirectories` loader now rejects a
symlink in the final JSON path or any existing ancestor before opening the
bounded file. This prevents an operator-supplied `root/link/dirs.json` from
redirecting the canonical member map into an unrelated directory; final-file
`O_NOFOLLOW` and stable-descriptor reads remain in place.

Missing path components remain valid for inputs that will be created later.
The Linux regression writes a canonical map below a real directory, exposes it
through a symlinked parent, and verifies that the loader fails closed. This is
local CLI input hardening only. It does not change the map JSON format, engine
identity, target-state transfer, service fencing, cross-host, or power-loss
semantics.
