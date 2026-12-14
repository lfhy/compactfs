# Direct Data client reuse (2026-12-15)

The Files direct path already shared one HTTP transport, but it constructed a
`clusterdata.Client` for every Data grant. A direct read window now builds one
short-lived client for all of its immutable grants, and one RF3 object upload
shares one client across its three PUTs. The client keeps an immutable
`Transfer`→credentials table, so each request is still signed and verified
with its exact grant. A renewed credential uses a new client on the retry.

The slot bound and transport behavior are unchanged (`3` for one window or RF3
object). HTTP connection reuse, Data descriptor/hash checks, RF3 receipts,
Lease/Fencing, mapping CAS and Sync/confirmation boundaries are unchanged.
This removes repeated local client/channel/closure allocation; it is not a
remote FIO, cross-host or NIC-rate qualification.

Focused direct read/RF3 write normal and race tests, Files vet and the pure-Go
build passed. No unrelated full matrix or long test was run.
