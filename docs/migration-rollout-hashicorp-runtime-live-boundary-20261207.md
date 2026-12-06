# Started rollback runtime target boundary

The runtime builder now has an authenticated three-member HTTP fixture that exercises the explicit target stop path. Each member receives a canonical stop request, publishes the target-owned accepted marker, runs the caller-owned cancel/wait hooks, publishes the stopped marker, and then completes after the shared state inventory boundary. Completion and stopped markers are checked for every manifest member and the canonical event order is asserted.

This is a same-host authenticated protocol and callback test using isolated disk4 state. It does not start the product Authority/target processes, prove Meta/Auth owner drain or quarantine effects, provide cross-host/shared-block or power-loss evidence, or qualify production performance. The server CLI remains fail-closed until those lifecycle callbacks are explicitly assembled.
