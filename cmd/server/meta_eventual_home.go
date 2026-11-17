package server

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

// metadataDelivery owns background senders and retention, borrowing the Home
// base until Close joins all work. It never participates in a foreground write.
type metadataDelivery struct {
	outbox  *meta.Outbox
	home    *replica.HomeEngine
	peers   []eventualMetaPeer
	senders []*replica.EventualSender
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	once    sync.Once
	mu      sync.Mutex
	errors  map[string]string
	closed  bool
	status  sync.WaitGroup
}

func startMetadataDelivery(ctx context.Context, cfg cluster.Config, options *eventualMetaOptions, home *replica.HomeEngine, capture func(context.Context) (*replica.EventualSnapshot, error)) (_ *metadataDelivery, result error) {
	homeConfig, err := options.HomeConfig(cfg)
	if err != nil {
		return nil, err
	}
	source, err := options.SourcePrincipal(cfg)
	if err != nil {
		return nil, err
	}
	peers, err := options.Peers(source)
	if err != nil {
		return nil, err
	}
	rpc, err := options.RPCConfig(cfg)
	if err != nil {
		return nil, err
	}
	outbox, err := meta.NewOutbox(home.Base(), homeConfig.Domain)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	d := &metadataDelivery{outbox: outbox, home: home, peers: peers, cancel: cancel, errors: make(map[string]string)}
	defer func() {
		if result != nil {
			d.Close()
		}
	}()
	for _, peer := range peers {
		sender, err := replica.NewEventualSender(replica.EventualSenderConfig{Outbox: outbox, Home: homeConfig, ReplicaID: peer.ID, Endpoint: peer.URL, RPC: rpc, Timeout: options.timeout, RetryInterval: options.retry, SnapshotTimeout: options.snapshotTimeout, CaptureSnapshot: capture})
		if err != nil {
			return nil, err
		}
		d.senders = append(d.senders, sender)
	}
	for i, sender := range d.senders {
		peer := peers[i]
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			if err := sender.Run(life); err != nil && life.Err() == nil {
				d.recordError("peer/"+peer.ID, err)
			}
		}()
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		ticker := time.NewTicker(options.retry)
		defer ticker.Stop()
		for {
			select {
			case <-life.Done():
				return
			case <-ticker.C:
				call, cancel := context.WithTimeout(life, options.timeout)
				err := d.prune(call)
				cancel()
				if life.Err() == nil {
					d.recordError("retention", err)
				}
			}
		}
	}()
	return d, nil
}

func (d *metadataDelivery) recordError(id string, err error) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	d.mu.Lock()
	previous := d.errors[id]
	if message == "" {
		delete(d.errors, id)
	} else {
		d.errors[id] = message
	}
	d.mu.Unlock()
	if message != "" && previous != message {
		fmt.Fprintf(os.Stderr, "compactfs metadata replication peer=%s: %s\n", id, message)
	}
}

// prune uses the complete configured set, even when a sender is offline or has
// stopped on an identity error. Removing a peer is an explicit config change.
func (d *metadataDelivery) prune(ctx context.Context) error {
	if len(d.peers) == 0 {
		return nil
	}
	ids := make([]string, len(d.peers))
	var floor uint64
	for i, peer := range d.peers {
		ids[i] = peer.ID
		cursor, err := d.outbox.AckCursor(ctx, peer.ID)
		if err != nil {
			return err
		}
		if i == 0 || cursor < floor {
			floor = cursor
		}
	}
	if floor == 0 {
		return nil
	}
	state, err := d.outbox.State(ctx)
	if err != nil || floor <= state.TrimmedThrough {
		return err
	}
	_, err = d.outbox.Prune(ctx, floor, ids, 4096)
	return err
}

type metadataPeerStatus struct {
	ID    string `json:"id"`
	Ack   uint64 `json:"ack"`
	Error string `json:"error,omitempty"`
}

type metadataDeliveryStatus struct {
	Consistency  string               `json:"consistency"`
	HomeEpoch    string               `json:"home_epoch"`
	LocalSeq     uint64               `json:"local_sequence"`
	Outbox       metadataOutboxStatus `json:"outbox"`
	Peers        []metadataPeerStatus `json:"peers"`
	RetentionErr string               `json:"retention_error,omitempty"`
}

type metadataOutboxStatus struct {
	Bytes          uint64 `json:"bytes"`
	Head           uint64 `json:"head"`
	TrimmedThrough uint64 `json:"trimmed_through"`
}

func (d *metadataDelivery) Status(ctx context.Context) (metadataDeliveryStatus, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return metadataDeliveryStatus{}, replica.ErrEventualClosed
	}
	d.status.Add(1)
	d.mu.Unlock()
	defer d.status.Done()
	position, err := d.home.Position(ctx)
	if err != nil {
		return metadataDeliveryStatus{}, err
	}
	state, err := d.outbox.State(ctx)
	if err != nil {
		return metadataDeliveryStatus{}, err
	}
	result := metadataDeliveryStatus{Consistency: "eventual", HomeEpoch: position.HomeEpoch, LocalSeq: position.Sequence, Outbox: metadataOutboxStatus{Bytes: state.Bytes, Head: state.Head, TrimmedThrough: state.TrimmedThrough}}
	for _, peer := range d.peers {
		cursor, err := d.outbox.AckCursor(ctx, peer.ID)
		if err != nil {
			return metadataDeliveryStatus{}, err
		}
		d.mu.Lock()
		message := d.errors["peer/"+peer.ID]
		d.mu.Unlock()
		result.Peers = append(result.Peers, metadataPeerStatus{ID: peer.ID, Ack: cursor, Error: message})
	}
	d.mu.Lock()
	result.RetentionErr = d.errors["retention"]
	d.mu.Unlock()
	return result, nil
}

func (d *metadataDelivery) Close() {
	d.once.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		d.cancel()
		for _, sender := range d.senders {
			_ = sender.Close()
		}
		d.wg.Wait()
		d.status.Wait()
	})
}
