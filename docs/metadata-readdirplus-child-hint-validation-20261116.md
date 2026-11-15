# READDIRPLUS child-pointer hint screen (2026-11-16)

Rejected. The prototype retained a bounded `[]*Inode` parallel to each
attribute page. On replay it passed the exact child pointer to
`RegisterLookupExisting`; the bridge still checked the parent dentry and
identity under its lock, and stale hints fell back to the existing by-name
registration. Hints were cleared on page reload, mode switch, seek and
release, and were populated only after successful lookup registration.

The screen used three fresh `/data1` mounts per action, bbolt metadata, one
100,000-file directory, and the same metadata benchmark. Base was the accepted
entry-reference candidate; the candidate added only the bounded hint and
validation branch. All runs reported zero benchmark errors and zero queue,
raw-pending, and queue-error counters.

| action | base SHA-256 | candidate SHA-256 | paired rates | median |
| --- | --- | --- | --- | ---: |
| `readdir` | `fa5def196241bd44b1d5acba852ee5c454ff08534f2bf2c290d058ce62f6e136` | `b6afdaac1cf6c4fb1df24d5c098fd4de55b4fba6f0bfa9a53b716ddee2b4fe74` | −7.27%, −7.33%, −13.97% | −7.33% |
| `readdir-stat` | `fa5def196241bd44b1d5acba852ee5c454ff08534f2bf2c290d058ce62f6e136` | `b6afdaac1cf6c4fb1df24d5c098fd4de55b4fba6f0bfa9a53b716ddee2b4fe74` | −4.85%, +2.85%, −9.57% | −4.85% |

Focused normal and race tests for the partial-replay and mode-switch cases
passed before the screen. The additional page storage and per-item hint branch
cost more than the replay savings under this workload, so the implementation
was removed without committing it.
