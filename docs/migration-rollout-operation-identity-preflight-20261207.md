# Started-rollback operation identity preflight (2026-12-07)

The server started-rollback actions load a caller-retained operation artifact
before opening Authority or target lifecycle work. The loader already required
canonical JSON and correct field lengths, but it accepted non-hex characters
inside that shape.

The loader now requires a 32-character lower-case hex migration ID, a
64-character lower-case hex operation token and a 64-character lower-case hex
fence digest. Focused regressions cover valid input plus short, uppercase and
non-hex variants and fail before any remote operation.

This is local artifact admission only. It does not create the operation,
change the Authority hold, or qualify a real target-process lifecycle,
cross-host networking, physical power loss or formal performance.
