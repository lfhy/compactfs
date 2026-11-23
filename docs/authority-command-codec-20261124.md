# Authority command codec

This document describes the engine-neutral command envelope introduced for the
Authority application log. It does not change the weighted Raft log format,
Authority snapshots, the persistent Entry JSON stored in bbolt, or Authority
startup and engine selection.

## Versioned envelope

`EncodeCommand` emits one canonical JSON object with fields in this order:

```json
{
  "format": "compactfs-authority-command",
  "version": 1,
  "entry": {
    "sequence": 9,
    "epoch": 7,
    "incarnation": "generation-a",
    "domain": "namespace",
    "payload": "bGVnYWN5LXBheWxvYWQ=",
    "previous": "00112233445566778899aabbccddeeff",
    "hash": "1705501752afdfab83a4a699db8fa79a"
  }
}
```

The compact form has no insignificant whitespace; the example is wrapped for
readability. `Entry` retains its existing JSON tags and hash domain. `decision`
is included only when set, as before.

The constants are:

- `CommandFormat = "compactfs-authority-command"`
- `CommandVersion = 1`
- `MaxCommandPayloadBytes = 64 MiB`

`EncodeCommand(Entry)` fixes the format and version. `DecodeCommand(data,
maxPayload)` returns the Entry and rejects a decoded payload larger than the
caller's configured limit. Production passes `Config.MaxEntryBytes`; the codec's
64 MiB ceiling is only the protocol maximum.

## Strict and backward-compatible decoding

The decoder accepts exactly one top-level JSON object and no trailing value or
garbage. It rejects duplicate keys at every object depth, unknown fields,
envelope fields with wrong JSON types, an absent or null Entry, and objects that
mix envelope and raw-Entry fields. Envelope fields must be exactly `format`,
`version`, and `entry`; Entry fields must be a subset of the existing Entry JSON
fields.

An unknown format, unknown version, or oversize payload fails closed. A payload
with no `format`, `version`, or `entry` key is decoded as the legacy raw Entry.
If any envelope key is present, the payload is treated only as an envelope and
is never retried as a legacy Entry. This prevents a damaged or future envelope
from being silently reinterpreted as a valid command.

After decoding, callers still perform all existing Entry validation, including
sequence continuity, hash verification, epoch/incarnation identity, decision
rules, registered-domain application, and native/domain watermark checks.

## Compatibility boundary

`weightedTransact` continues to encode the exact legacy raw `Entry` JSON bytes
with `encodeLegacyCommand`, whose representation is `json.Marshal(Entry)`. The
weighted Raft WAL and membership messages therefore do not gain the envelope.
`applyWeighted` uses `DecodeCommand`, so existing journals remain readable while
another engine may submit the versioned form.

The `CPFSAUS1` Authority snapshot payload and its journal frames remain raw Entry
JSON and are unchanged. The command envelope is not a snapshot format.

## Regression coverage

`command_codec_test.go` covers deterministic versioned roundtrip and golden
bytes, legacy golden bytes, wrong format/version, trailing values, duplicate and
unknown fields, malformed/mixed envelopes, payload limits, and both versioned
and legacy application through `applyWeighted`.
`weighted_command_codec_test.go` runs a real weighted Authority transaction,
stops the leader, reads its Raft WAL, and verifies that the committed command is
still canonical legacy Entry JSON rather than the versioned envelope.
