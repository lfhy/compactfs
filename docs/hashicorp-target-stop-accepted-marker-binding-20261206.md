# HashiCorp accepted-marker directory binding (2026-12-06)

`PublishHashiCorpTargetStopAcceptedMarker` now canonicalizes the supplied
target member directory and requires the marker's `IntentPath` to be exactly
that directory's reserved stop-intent path. A marker built for one member
cannot be published under another member root, even when its JSON is otherwise
valid. This is a caller-owned path-binding guard; it does not add callback,
Stop/Wait, inventory, End, cross-host or power-loss evidence.

The normal and race accepted-marker tests retain exact retry, fork and malformed
file coverage and add a directory-drift negative control.
