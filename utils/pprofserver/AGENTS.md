# utils/pprofserver

Opt-in Go runtime profile listener for processes that do not own a storage
diagnostics service, currently the FUSE mount daemon.

- Only literal loopback IP:port values are accepted; hostnames, wildcards and
  non-loopback addresses are rejected before bind.
- The mux explicitly registers the standard Go profile handlers, including
  goroutine, block, mutex, CPU, heap, allocs, trace and cmdline. It does not
  use `DefaultServeMux`.
- `Close` stops admission, shuts down the listener and joins admitted
  handlers. It restores the previous mutex sampling fraction and disables the
  block sampling rate it enabled; Go has no getter for the prior block rate.
  Repeated calls return the same result.
- Profiling is diagnostic only. It does not imply a performance result or
  alter storage, sync or confirmation semantics.
