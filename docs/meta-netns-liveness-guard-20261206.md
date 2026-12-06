# Meta netns minority liveness guard

The Meta HashiCorp/veth, weighted/veth and HashiCorp/iptables product gates now assert that every follower whose transport is cut remains alive before the no-majority check. A crashed follower can otherwise make the leader lose quorum and cause the HTTP or mutation assertions to look like a network-isolation pass. The assertions do not change transport, consensus or process lifecycle behavior.

The opt-in gates remain same-host Linux tests and use only their isolated disk4 artifacts. They do not provide cross-host, physical power-loss, operator drain, production rollback or formal performance qualification.
