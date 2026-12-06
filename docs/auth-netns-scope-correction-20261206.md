# Auth netns evidence scope correction (2026-12-06)

The current HashiCorp Auth netns helper starts
`os.Args[0] -test.run=^TestAuthHashiCorpNetworkProcessHelper$` inside each
namespace. That test entry point calls the real `AuthServer.Run` and exercises
its HashiCorp mTLS/Authority lifecycle, but it is the Go test ELF rather than a
`compactfs auth` CLI/product ELF. The accepted target-stop RPC and
`RunWithHashiCorpTargetStop` evidence therefore remain valid AuthServer.Run
lifecycle evidence and same-host network evidence only.

Historical matrix entries that called this helper a product ELF are retained as
history but are no longer used to claim a CLI/product-ELF gate. Meta's separate
netns tests launch the pure-Go `compactfs` product binary and remain separate
evidence. A real `compactfs auth` netns gate is still open; neither scope is
cross-host, physical-power-loss or formal-performance qualification.
