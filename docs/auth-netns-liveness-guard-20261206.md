# Auth netns liveness guard

The Auth weighted and HashiCorp Linux netns gates now check the subprocess
after each veth isolation has made its HTTP endpoint unreachable. A failed
process must not satisfy an isolation assertion merely by disappearing: the
single-follower case requires the isolated follower to remain alive, and the
two-follower case requires the minority leader to remain alive before the
no-majority status and mutation checks.

This is a test-correctness boundary. It does not change the transport or
consensus implementation, and it remains same-host Linux namespace evidence.
It does not qualify cross-host networking, physical power loss, operator
drain/fence, or the production migration lifecycle.
