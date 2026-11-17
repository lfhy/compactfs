package meta

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

const mutationSnapshotOfferBucket = "replica_snapshot_offer_v1"

// Validate checks the canonical identity and bounded framing metadata of a
// complete mutation snapshot. It cannot authenticate the stream or prove that
// a replica installed it; those are the transport owner's responsibilities.
func (info MutationSnapshotInfo) Validate() error {
	if info.Version != MutationSnapshotVersion || validateMutationSnapshotHome(HomeConfig{Domain: info.Domain, HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch}) != nil {
		return ErrMutationSnapshot
	}
	headerBytes := uint64(12 + 6 + len(info.Domain) + len(info.HomeIncarnation) + len(info.HomeEpoch) + 8 + 33)
	if info.Bytes < headerBytes || info.Bytes > 1<<40 || info.Records > min(uint64(1<<24), uint64(^uint(0)>>1)/256) || info.Records > (info.Bytes-headerBytes)/15 || info.Bytes-headerBytes > info.Records*mutationSnapshotMaxRecord {
		return ErrMutationSnapshot
	}
	digest, err := hex.DecodeString(info.XXH3)
	if err != nil || len(digest) != 16 || hex.EncodeToString(digest) != info.XXH3 {
		return ErrMutationSnapshot
	}
	return nil
}

type mutationSnapshotOffer struct {
	Version   int                  `json:"version"`
	Info      MutationSnapshotInfo `json:"info"`
	Confirmed bool                 `json:"confirmed"`
}

func (o *Outbox) snapshotSyncer(replica string) (Syncer, error) {
	if o == nil || o.base == nil || !validReplicaID(replica) || !validEventToken(replica, 128) {
		return nil, ErrMutationSnapshot
	}
	syncer, ok := o.base.(Syncer)
	if !ok {
		return nil, fmt.Errorf("%w: snapshot offers require Syncer", ErrMutationSnapshot)
	}
	return syncer, nil
}

func readMutationSnapshotOffer(tx ReadTx, domain, replica string) (mutationSnapshotOffer, bool, error) {
	var offer mutationSnapshotOffer
	data, err := tx.Get([]byte(mutationSnapshotOfferBucket), mutationAckKey(domain, replica))
	if errors.Is(err, ErrNotFound) {
		return offer, false, nil
	}
	if err != nil {
		return offer, false, err
	}
	if err := json.Unmarshal(data, &offer); err != nil {
		return offer, false, errors.Join(ErrMutationSnapshot, err)
	}
	if offer.Version != MutationSnapshotVersion || offer.Info.Domain != domain || offer.Info.Validate() != nil {
		return offer, false, ErrMutationSnapshot
	}
	return offer, true, nil
}

func writeMutationSnapshotOffer(tx Tx, domain, replica string, offer mutationSnapshotOffer) error {
	encoded, err := json.Marshal(offer)
	if err != nil {
		return err
	}
	return tx.Put([]byte(mutationSnapshotOfferBucket), mutationAckKey(domain, replica), encoded)
}

func readMutationSnapshotAck(tx ReadTx, domain, replica string) (uint64, bool, error) {
	data, err := tx.Get([]byte(mutationAckBucket), mutationAckKey(domain, replica))
	if errors.Is(err, ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if len(data) != 8 {
		return 0, false, ErrMutationEvent
	}
	return binary.BigEndian.Uint64(data), true, nil
}

func checkMutationSnapshotSource(tx ReadTx, info MutationSnapshotInfo) (OutboxState, error) {
	marker, found, err := readHomePosition(tx, info.Domain)
	if err != nil {
		return OutboxState{}, err
	}
	if !found || marker.HomeIncarnation != info.HomeIncarnation || marker.HomeEpoch != info.HomeEpoch {
		return OutboxState{}, ErrHomeEpoch
	}
	state, err := readOutboxState(tx, info.Domain)
	if err != nil {
		return state, err
	}
	if marker.Sequence != state.Head {
		return state, ErrMutationEventConflict
	}
	if info.Sequence > marker.Sequence {
		return state, ErrMutationEventOrder
	}
	return state, nil
}

// IssueSnapshot durably authorizes one peer's exact snapshot receipt. The
// caller must have captured/verified the complete image, serialize that peer's
// event delivery and retain its S+1 suffix until acknowledgement. A newer offer
// supersedes the previous one. The same sequence may only reuse identical Info;
// issuing that same Info again makes it pending again, allowing a lost disk to
// be rebuilt even when Home has made no new mutation. No ACK is advanced here.
func (o *Outbox) IssueSnapshot(ctx context.Context, replica string, info MutationSnapshotInfo) error {
	syncer, err := o.snapshotSyncer(replica)
	if err != nil {
		return err
	}
	if err := info.Validate(); err != nil {
		return err
	}
	if info.Domain != o.domain {
		return ErrHomeEpoch
	}
	err = o.base.Update(ctx, func(tx Tx) error {
		state, err := checkMutationSnapshotSource(tx, info)
		if err != nil {
			return err
		}
		cursor, _, err := readMutationSnapshotAck(tx, o.domain, replica)
		if err != nil {
			return err
		}
		if info.Sequence < cursor || info.Sequence < state.TrimmedThrough {
			return ErrMutationEventOrder
		}
		old, found, err := readMutationSnapshotOffer(tx, o.domain, replica)
		if err != nil {
			return err
		}
		if found {
			if info.HomeIncarnation != old.Info.HomeIncarnation || info.HomeEpoch != old.Info.HomeEpoch {
				return ErrHomeEpoch
			}
			if info.Sequence < old.Info.Sequence {
				return ErrMutationEventOrder
			}
			if info.Sequence == old.Info.Sequence && info != old.Info {
				return ErrMutationEventConflict
			}
			if info == old.Info && !old.Confirmed {
				return nil
			}
		}
		return writeMutationSnapshotOffer(tx, o.domain, replica, mutationSnapshotOffer{Version: MutationSnapshotVersion, Info: info})
	})
	if err != nil {
		return err
	}
	return syncer.Sync(ctx)
}

// PendingSnapshot returns a durably issued, unconfirmed offer. It Syncs after
// reading so even a concurrently issued RAM offer is covered by that barrier.
// Failed barriers never expose an uncertain offer. Confirmed offers remain stored for AckSnapshot
// retries, but are not pending. The returned Info owns all its data.
func (o *Outbox) PendingSnapshot(ctx context.Context, replica string) (MutationSnapshotInfo, bool, error) {
	syncer, err := o.snapshotSyncer(replica)
	if err != nil {
		return MutationSnapshotInfo{}, false, err
	}
	var info MutationSnapshotInfo
	var pending bool
	err = o.base.View(ctx, func(tx ReadTx) error {
		offer, found, err := readMutationSnapshotOffer(tx, o.domain, replica)
		if err != nil || !found {
			return err
		}
		if _, err := checkMutationSnapshotSource(tx, offer.Info); err != nil {
			return err
		}
		if !offer.Confirmed {
			info, pending = offer.Info, true
		}
		return nil
	})
	if err != nil {
		return MutationSnapshotInfo{}, false, err
	}
	if err := syncer.Sync(ctx); err != nil {
		return MutationSnapshotInfo{}, false, err
	}
	return info, pending, nil
}

// AckSnapshot advances a peer's ACK only for its exact, durably issued image.
// A target status sequence alone is never sufficient. The caller verifies the
// authenticated durable install receipt before invoking this method. ACK and
// offer confirmation share one transaction. Confirmed Info is retained so a
// lost reply or failed source Sync can retry without an event record at S.
// Every success, including an identical retry after later event ACKs, Syncs.
func (o *Outbox) AckSnapshot(ctx context.Context, replica string, info MutationSnapshotInfo) error {
	syncer, err := o.snapshotSyncer(replica)
	if err != nil {
		return err
	}
	if err := info.Validate(); err != nil {
		return err
	}
	if info.Domain != o.domain {
		return ErrHomeEpoch
	}
	err = o.base.Update(ctx, func(tx Tx) error {
		state, err := checkMutationSnapshotSource(tx, info)
		if err != nil {
			return err
		}
		offer, found, err := readMutationSnapshotOffer(tx, o.domain, replica)
		if err != nil {
			return err
		}
		if !found || offer.Info != info {
			return ErrMutationEventConflict
		}
		cursor, exists, err := readMutationSnapshotAck(tx, o.domain, replica)
		if err != nil {
			return err
		}
		if offer.Confirmed {
			if cursor < info.Sequence {
				return ErrMutationEventConflict
			}
			return nil
		}
		if info.Sequence < cursor || info.Sequence < state.TrimmedThrough {
			return ErrMutationEventOrder
		}
		if !exists || cursor < info.Sequence {
			var encoded [8]byte
			binary.BigEndian.PutUint64(encoded[:], info.Sequence)
			if err := tx.Put([]byte(mutationAckBucket), mutationAckKey(o.domain, replica), encoded[:]); err != nil {
				return err
			}
		}
		offer.Confirmed = true
		return writeMutationSnapshotOffer(tx, o.domain, replica, offer)
	})
	if err != nil {
		return err
	}
	return syncer.Sync(ctx)
}
