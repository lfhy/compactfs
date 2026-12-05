# Authority fixture ephemeral ports

Two independent `fs/cluster/authority` test binaries previously bound the same
`127.0.0.1:23001` address through `hashicorpMarkerConfig`. Concurrent
validation runs therefore failed in migration-fence fixtures before reaching
the behavior under test.

The helper now obtains a fresh loopback address from the kernel, closes the
probe listener, and supplies it to both the bind and advertise fields. Test
members remain a single voter with the same identity, TLS transport and real
`Node.Start` path; only the fixed address allocation changed. This does not
change production configuration, consensus, wire or durability behavior.

The affected package passes alone after the failure, and the full repository
suite is rerun without another test process sharing its ports.
