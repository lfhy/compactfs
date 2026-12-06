# Auth owner-drain operation session

`AuthServer.Run` now creates a `MigrationOwnerDrainSession` with the Run
lifecycle context after the native Auth server is opened. The authenticated
`authority.migration.operation.begin` and `.end` routes inject the session
callbacks through `AdminMigrationHandlerWithQuiesceAndOperations`, so the
Authority package still performs the admin-role and strict JSON/duplicate-key
checks before dispatch.

The session's Auth callback uses `QuiesceForAuthorityMigration`, holding the
Auth mutation and apply barriers while the durable Authority operation token
is held. End must validate and succeed before the callback returns. A failed
End can be retried; parent shutdown releases the local callback but is not
reported as distributed End success. The session is joined before Auth's
native drain/Authority close during normal Run cleanup.

This commit closes only the Auth local owner-barrier boundary. It does not
provide Meta generation ownership, target Stop/Wait, all-member inventory,
quarantine, a started rollback executor, weighted-to-HashiCorp conversion,
cross-host networking, or physical power-loss evidence. Those acceptance rows
remain open.
