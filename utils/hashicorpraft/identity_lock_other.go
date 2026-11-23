//go:build !linux

package hashicorpraft

import "fmt"

func claimIdentityDirectory(string) (func(), error) {
	return nil, fmt.Errorf("%w: directory locking is implemented only on Linux", ErrIdentityUnknown)
}
