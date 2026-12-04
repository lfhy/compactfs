# HashiCorp whole-transition leader-window history binding（2026-12-04）

The authenticated whole-target collector now compares the initial and final captures from the same leader for both retained seed history and the seed snapshot tree. A changed `SeedHistory` or `SeedTree` is rejected before the proof set is sealed.

Cross-member `LogsSHA256`, local FSM index, and recovery snapshot values remain intentionally independent; the existing contract compares their shared application cut and exact source/domain effects. This change only binds the same leader's two observations, which must cover one unchanged window.

The focused regression mutates each leader-window record and confirms `ErrNotReady`; identical captures remain accepted. This is proof-set integrity only and does not grant serving, complete source operator drain, cross-host, power-loss, or formal performance qualification.
