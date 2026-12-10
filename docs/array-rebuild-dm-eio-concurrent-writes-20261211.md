# RAID/EC dm EIO with overlapping rebuild writes (2026-12-11)

## Change

`TestArrayRebuildDMIOErrorDuringWrite` previously installed a real device-mapper
`error` table after the replacement member was initialized, waited for the
rebuild to stop, and only then exercised writes. That covered a real kernel
fault and rebuild recovery, but not a write launched while the rebuild was
still running.

The test now arms four writer goroutines inside the rebuild step hook,
immediately after the real kernel `error` table is live. A shared signal closes
when the first worker reaches the call boundary for its new-key `Put`; the
rebuild hook waits for that signal before allowing the next rebuild step. The
write set includes six keys whose selected layout contains `member-0` and, when
the layout permits it, six keys that avoid `member-0`.

The assertions are:

- every selected write must fail with `ErrArrayUnavailable` carrying the
  kernel EIO/read-only denial and must leave no commit record on any member;
- an independent write must commit and read back, so a single EIO member does
  not become a process-wide or array-wide write lock;
- every successful independent payload must still match after the operator
  restores the linear table, runs `e2fsck`, remounts, and resumes the same
  rebuild state directory;
- failed selected keys must remain absent after recovery; and
- the resumed rebuild must reach `complete` with zero failed repairs and no
  pending repairs, followed by a new write/readback and all seeded readbacks.

This is a test-only change. Product code, wire format, volume format, Sync,
RF3, lease/fencing, owner markers and confirmation semantics are unchanged.

## Exact run

The test binary was built from clean baseline `4ae9b3c7` plus this test change:

```text
CGO_ENABLED=0 GOWORK=off go test -c \
  -o /srv/compactfs-xfs/disk4/mw-dm-concurrent-current-4ae9b3c7/backend.test \
  ./fs/backend
```

Test binary SHA-256:

```text
35f3eb2f84ac17d4115ac9e59fc3da040f16df49da6afa33229c955c05b95c68
```

It was then run three times against isolated disk4 storage:

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/mw-dm-concurrent-current-4ae9b3c7 \
  .../backend.test \
  -test.run '^TestArrayRebuildDMIOErrorDuringWrite$' \
  -test.count=3 -test.v
```

All three iterations passed. In every RAID10 iteration the logged overlap was
`selected=6 independent=6 failed_closed=6 successful=6`; in every EC(k=4,m=2)
iteration it was `selected=6 independent=0 failed_closed=6 successful=0`.
RAID10 subtests took 0.37-0.40 s and EC subtests 0.43-0.47 s. This records the
observed topology rather than treating EC's all-member selection as an
independent-write success.

The focused race run also passed:

```text
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/mw-dm-concurrent-current-4ae9b3c7 \
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^TestArrayRebuildDMIOErrorDuringWrite$' -count=2
ok github.com/lfhy/compactfs/fs/backend 3.236s
```

The complete normal package passed in `16.837s`.

## Retained evidence

The evidence root is
`/srv/compactfs-xfs/disk4/mw-dm-concurrent-current-4ae9b3c7`. The final exact
binary left these six member roots:

- `array-rebuild-dmio-raid10-2938798711`;
- `array-rebuild-dmio-ec-1244476251`;
- `array-rebuild-dmio-raid10-3191073481`;
- `array-rebuild-dmio-ec-1516781269`;
- `array-rebuild-dmio-raid10-549830278`; and
- `array-rebuild-dmio-ec-315718372`.

The first run of the strengthened test is retained but is not counted as PASS:
RAID10 `array-rebuild-dmio-raid10-2292860510` and EC
`array-rebuild-dmio-ec-429037679` stopped with
`read-only file system` because the kernel emergency-remounted ext4 after the
injected write. The assertion had originally accepted only literal EIO. The
test now accepts the real kernel read-only denial on the same fault path and
still requires every write outcome to be `ErrArrayUnavailable` with no record.

No mount, loop device or mapper from the new runs remained after cleanup. One
older mount under `/srv/compactfs-xfs/disk4/array-flakey-6a6d8cc2` belongs to
separate retained evidence and was not touched.

## Qualification boundary

This is same-host loopback storage with a real Linux loop/device-mapper/ext4
kernel error target. It is not physical media removal, hot swap, torn writes,
controller-cache/power-loss, cross-host, 24-hour retention, or formal
performance. Those remain OPEN.

