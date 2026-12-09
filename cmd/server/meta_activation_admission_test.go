package server

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// activationGenerationAuthority serves one captured activation generation. A
// ViewBarrier must observe exactly what Status reports, like the live
// Authority does under its gate.
type activationGenerationAuthority struct {
	status cm.Status
	fence  *cm.DeletionFence
}

func (a *activationGenerationAuthority) Status() cm.Status { return a.status }

func (a *activationGenerationAuthority) ViewBarrier(ctx context.Context, fn func(cm.Status) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(a.status)
}

func (a *activationGenerationAuthority) DeletionFenceState() (cm.DeletionFence, bool) {
	if a.fence == nil {
		return cm.DeletionFence{}, false
	}
	return *a.fence, true
}

// A leader that loses and regains leadership activates a new term/activation
// while the placement store still holds the retired generation's admission.
// BindAuthorityIdentity is itself a placement commit, so the activation must
// publish the new admission before binding; otherwise the old gate rejects the
// bind forever and /healthz never republishes the Files service.
func TestMetaPlacementActivationBindsUnderNewGenerationAdmission(t *testing.T) {
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store, err := clusterstore.Open(clusterstore.Config{
		Path:   filepath.Join(t.TempDir(), "placement.db"),
		Client: client,
		Nodes:  func() []clusterstore.Member { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	// An authority commit runs the admission-wrapped prepare; this test stops
	// at the admission boundary and does not need to persist the record.
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := prepare(ctx, 0)
		return err
	})

	retired := cm.Status{
		ClusterID: "activation-admission", NodeID: "meta-1", Incarnation: "incarnation",
		Epoch: 1, Term: 2, Activation: 1, Ready: true, Active: true,
	}
	current := retired
	current.Term, current.Activation = 3, 2
	authority := &activationGenerationAuthority{status: current}
	ctx := context.Background()

	// Reproduce the retired gate left behind by the previous activation.
	store.SetAdmission(clusterstore.AdmissionFunc(metaServiceGeneration{authority: authority, expected: retired}.Admit))
	if err := store.BindAuthorityIdentity(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("retired generation admission accepted identity bind: err=%v", err)
	}

	generation := metaServiceGeneration{authority: authority, expected: current}
	scope := namespaceAuthorityScope{directCommitAdmission: generation.Admit}
	if err := activateMetaPlacementIdentity(ctx, store, scope, generation); err != nil {
		t.Fatalf("activation could not bind under the new generation: %v", err)
	}
}

// A deletion fence freezes file publication, not leadership identity binding.
// If the identity bind itself were refused while a GC sweep holds a fence, a
// standby could never activate and the Data inventory the sweep is waiting for
// could never be served. The bind must use the generation-only admission; the
// full publication admission must still be installed before Files opens.
func TestMetaPlacementActivationBindsDuringDeletionFence(t *testing.T) {
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store, err := clusterstore.Open(clusterstore.Config{
		Path:   filepath.Join(t.TempDir(), "placement.db"),
		Client: client,
		Nodes:  func() []clusterstore.Member { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := prepare(ctx, 0)
		return err
	})
	current := cm.Status{
		ClusterID: "activation-fence", NodeID: "meta-1", Incarnation: "incarnation",
		Epoch: 1, Term: 3, Activation: 2, Ready: true, Active: true,
	}
	fence := &cm.DeletionFence{ID: "0123456789abcdef0123456789abcdef", Epoch: 1}
	authority := &activationGenerationAuthority{status: current, fence: fence}
	generation := metaServiceGeneration{authority: authority, expected: current}
	scope := namespaceAuthorityScope{directCommitAdmission: generation.Admit}
	if err := activateMetaPlacementIdentity(context.Background(), store, scope, generation); err != nil {
		t.Fatalf("activation identity bind was blocked by the deletion fence: %v", err)
	}
	// The full gate must replace the generation-only bind gate after success.
	if err := store.BindAuthorityIdentity(context.Background()); !errors.Is(err, syscall.EBUSY) || !errors.Is(err, cm.ErrDeletionFenceActive) {
		t.Fatalf("post-activation publication admission did not retain the fence: %v", err)
	}
}
