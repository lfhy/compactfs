package files

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster"
)

// directDeferredGrants collects the independently planned write grants of one
// bounded begin/prepare batch. It changes only when credentials are signed:
// every item still owns its lease, placement reservation, plan identity and
// final admission checks. The batch handler signs all collected grants in one
// fresh generation view after every item has prepared, instead of taking one
// Authority read barrier per item.
type directDeferredGrants struct {
	mu     sync.Mutex
	groups []directDeferredGrantGroup
}

type directDeferredGrantGroup struct {
	object  *directObject
	targets []dataGrant
	grants  []cluster.Grant
}

func (d *directDeferredGrants) add(object *directObject, targets []dataGrant, grants []cluster.Grant) error {
	if d == nil || object == nil || len(grants) == 0 || len(targets) != len(grants) {
		return errors.New("deferred write grants require an object and matching targets")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.groups = append(d.groups, directDeferredGrantGroup{
		object: object, targets: append([]dataGrant(nil), targets...), grants: append([]cluster.Grant(nil), grants...),
	})
	return nil
}

func (d *directDeferredGrants) snapshot() []directDeferredGrantGroup {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]directDeferredGrantGroup(nil), d.groups...)
}

// issue signs the complete batch through s.issueBatch. With the production
// generation-bound issuer this is one Authority view for every grant in the
// batch; plain issuers retain their own batch semantics.
func (s *Server) issueDeferredGrants(ctx context.Context, p cluster.Principal, deferred *directDeferredGrants) error {
	groups := deferred.snapshot()
	if len(groups) == 0 {
		return nil
	}
	total := 0
	for _, group := range groups {
		total += len(group.grants)
	}
	if total == 0 {
		return nil
	}
	all := make([]cluster.Grant, 0, total)
	for _, group := range groups {
		all = append(all, group.grants...)
	}
	credentials, err := s.issueBatch(ctx, p.AccessKeyID, all)
	if err != nil {
		return err
	}
	if len(credentials) != len(all) {
		return fmt.Errorf("deferred write batch issuer returned %d credentials for %d grants", len(credentials), len(all))
	}
	offset := 0
	for index := range groups {
		group := &groups[index]
		for targetIndex := range group.targets {
			group.targets[targetIndex].Credentials = credentials[offset+targetIndex]
		}
		group.object.Grants = group.targets
		offset += len(group.grants)
	}
	return nil
}
