// Package procetcd keeps a braid.services/proc cluster's membership in
// etcd. A node registers under a lease it keeps alive, and its peers
// resolve its address from there. When the lease ends because etcd stopped
// hearing from the node for the TTL, though its connections may still be
// up, every node that watches the cluster drops its links to it, and
// monitors across them fire Down{noconnection}.
//
// One Cluster serves every node of a process as its Resolver and
// Membership. proc publishes nothing itself: the application registers a
// node after its Start, and withdraws it after its Stop.
//
//	cluster := procetcd.New(etcdClient, "/braid/prod")
//	node, err := proc.NewNode(proc.Config{
//		Name:     "orders-1",
//		Resolver: cluster, Membership: cluster,
//		Admit:    admit, // what the peers' credentials prove
//	})
//	// after node.Start:
//	withdraw, err := cluster.Register(ctx, node.ID(), "10.0.0.5:9000", nil)
//	// after node.Stop:
//	err = withdraw(ctx)
//
// Each node is one key, <prefix>/nodes/<name>, holding its name,
// incarnation, address and metadata as JSON. A node that registers a name
// already present replaces it: a restarted node supersedes its previous
// incarnation, whose lease may not have ended yet. An older incarnation
// never replaces a newer one, so incarnations must grow with each start:
// with proc's default, the start time, the hosts' clocks must agree.
package procetcd

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"braid.services/proc"
)

var (
	// ErrNotRegistered is returned by Resolve for a node absent from etcd.
	ErrNotRegistered = errors.New("procetcd: node is not registered")
	// ErrSuperseded is returned by Register when a newer incarnation of the
	// node is registered.
	ErrSuperseded = errors.New("procetcd: a newer incarnation is registered")

	errReplaced = errors.New("procetcd: another registration holds the same incarnation")
)

// Option configures New.
type Option func(*Cluster)

// WithTTL sets the lease TTL, how long a node that stops answering stays
// registered. It is rounded up to whole seconds, and etcd raises one under
// its own minimum. Zero or less leaves the default, 10s.
func WithTTL(d time.Duration) Option {
	return func(c *Cluster) {
		if d > 0 {
			c.ttl = int64((d + time.Second - 1) / time.Second)
		}
	}
}

// WithRetry sets the pause before registering again after a lost lease, and
// before listing again after a broken watch. Zero or less leaves the
// default, 1s.
func WithRetry(d time.Duration) Option {
	return func(c *Cluster) {
		if d > 0 {
			c.retry = d
		}
	}
}

// WithLogger sets the logger. Default slog.Default().
func WithLogger(l *slog.Logger) Option { return func(c *Cluster) { c.log = l } }

// Cluster implements proc.Resolver and proc.Membership on etcd, and
// registers nodes for them to find. One value serves every node of a
// process.
type Cluster struct {
	kv      clientv3.KV
	lease   clientv3.Lease
	watcher clientv3.Watcher
	prefix  string // the prefix New was given, without a trailing slash, + "/nodes/"
	ttl     int64
	retry   time.Duration
	log     *slog.Logger
	closed  <-chan struct{} // closed with the client New was given; nil, never
}

var (
	_ proc.Resolver   = (*Cluster)(nil)
	_ proc.Membership = (*Cluster)(nil)
)

// New returns a Cluster keeping its keys under prefix.
func New(cli *clientv3.Client, prefix string, opts ...Option) *Cluster {
	c := newCluster(cli, cli, cli, prefix, opts...)
	c.closed = cli.Ctx().Done()
	return c
}

func newCluster(kv clientv3.KV, lease clientv3.Lease, watcher clientv3.Watcher, prefix string, opts ...Option) *Cluster {
	c := &Cluster{
		kv: kv, lease: lease, watcher: watcher,
		prefix: strings.TrimSuffix(prefix, "/") + "/nodes/",
		ttl:    10,
		retry:  time.Second,
	}
	for _, o := range opts {
		o(c)
	}
	c.log = cmp.Or(c.log, slog.Default())
	return c
}

type record struct {
	Name        string            `json:"name"`
	Incarnation uint64            `json:"incarnation"`
	Addr        string            `json:"addr,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

func (c *Cluster) key(name string) string { return c.prefix + name }

// decode reads the record under name's key, refusing one that names
// another node.
func decode(name string, value []byte) (record, error) {
	var r record
	if err := json.Unmarshal(value, &r); err != nil {
		return record{}, fmt.Errorf("procetcd: bad record for %s: %w", name, err)
	}
	if r.Name != name {
		return record{}, fmt.Errorf("procetcd: bad record for %s: it names %q", name, r.Name)
	}
	return r, nil
}

func (r record) member() proc.Member {
	return proc.Member{Name: r.Name, Incarnation: r.Incarnation, Metadata: r.Metadata}
}

// listed is a member and the revisions at which its key was created and last put.
type listed struct {
	member  proc.Member
	rev     int64 // the record's ModRevision
	created int64 // the key's CreateRevision
}

// isClosed reports whether ch is closed; a nil ch never is.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Resolve returns the address a node registered.
func (c *Cluster) Resolve(ctx context.Context, node string) (string, error) {
	resp, err := c.kv.Get(ctx, c.key(node))
	if err != nil {
		return "", fmt.Errorf("procetcd: resolve %s: %w", node, err)
	}
	if len(resp.Kvs) == 0 {
		return "", fmt.Errorf("%w: %s", ErrNotRegistered, node)
	}
	r, err := decode(node, resp.Kvs[0].Value)
	if err != nil {
		return "", err
	}
	if r.Addr == "" {
		return "", fmt.Errorf("procetcd: %s registered without an address", node)
	}
	return r.Addr, nil
}

// list reads every node's record, by name, skipping those it cannot read.
func (c *Cluster) list(ctx context.Context) (map[string]listed, int64, error) {
	resp, err := c.kv.Get(ctx, c.prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, fmt.Errorf("procetcd: list: %w", err)
	}
	known := make(map[string]listed, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		name := strings.TrimPrefix(string(kv.Key), c.prefix)
		r, err := decode(name, kv.Value)
		if err != nil {
			c.log.Warn("skipping member", "key", string(kv.Key), "err", err)
			continue
		}
		known[name] = listed{r.member(), kv.ModRevision, kv.CreateRevision}
	}
	return known, resp.Header.Revision, nil
}

// Only keep changes a registration after Register returns, until it closes done.
type registration struct {
	id      proc.NodeID
	value   []byte
	lease   clientv3.LeaseID
	pending clientv3.LeaseID // a put whose reply and cleanup both failed
}

// Register publishes node id, at addr, with metadata, under a lease and
// keeps the lease alive: the application calls it after the node's Start,
// and withdraw after its Stop, as proc publishes nothing itself. It refuses
// a node without a name or an address, and a name, address or metadata that
// is not valid UTF-8. If the lease is lost (etcd let it end, or answered no
// keepalive in time), it registers again after the retry interval, and again
// after each try that fails, until one works or withdraw is called, until it
// finds another registration of the same or a newer incarnation, or until
// the etcd client is closed. Register itself replaces a record of the same
// incarnation and fails with ErrSuperseded while a newer one is registered.
//
// withdraw stops the keeper and revokes each lease that may hold the key,
// including one whose put etcd did not answer. A lease etcd ended already
// counts as revoked. It waits no longer than its ctx. One that fails may
// be called again, and once one has returned nil, the next does nothing.
// Closing the client leaves the leases to expire by themselves, and a
// withdraw with a lease to revoke then fails.
func (c *Cluster) Register(ctx context.Context, id proc.NodeID, addr string, metadata map[string]string) (withdraw func(context.Context) error, err error) {
	if id.Name == "" {
		return nil, errors.New("procetcd: register: the node has no name")
	}
	if addr == "" {
		return nil, fmt.Errorf("procetcd: register %v: no address", id)
	}
	value, err := json.Marshal(record{Name: id.Name, Incarnation: id.Incarnation, Addr: addr, Metadata: metadata})
	if err != nil {
		return nil, fmt.Errorf("procetcd: register %v: %w", id, err)
	}
	r := &registration{id: id, value: value}
	if err := c.publish(ctx, r); err != nil {
		return nil, err
	}
	kctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go c.keep(kctx, r, done)
	var withdrawn atomic.Bool
	return func(ctx context.Context) error {
		if withdrawn.Load() {
			return nil
		}
		stop()
		select {
		case <-done:
		case <-ctx.Done():
			if !isClosed(done) {
				return fmt.Errorf("procetcd: withdraw %v: %w", id, ctx.Err())
			}
		}
		for _, lease := range [...]clientv3.LeaseID{r.pending, r.lease} {
			if err := c.revoke(ctx, lease); err != nil {
				return fmt.Errorf("procetcd: withdraw %v: %w", id, err)
			}
		}
		withdrawn.Store(true)
		return nil
	}, nil
}

func (c *Cluster) publish(ctx context.Context, r *registration) error {
	// Settle an uncertain put before risking another.
	if err := c.revoke(ctx, r.pending); err != nil {
		return err
	}
	r.pending = 0
	grant, err := c.lease.Grant(ctx, c.ttl)
	if err != nil {
		return fmt.Errorf("procetcd: register %v: %w", r.id, err)
	}
	if err := c.claim(ctx, r, grant.ID); err != nil {
		if r.lease != 0 { // Only keep may clean up beyond its caller's deadline.
			ctx = context.WithoutCancel(ctx)
		}
		ctx, cancel := context.WithTimeout(ctx, time.Duration(c.ttl)*time.Second)
		defer cancel()
		if c.revoke(ctx, grant.ID) == nil {
			r.pending = 0
		}
		return err
	}
	r.lease = grant.ID
	return nil
}

func (c *Cluster) revoke(ctx context.Context, lease clientv3.LeaseID) error {
	if lease == 0 {
		return nil
	}
	_, err := c.lease.Revoke(ctx, lease)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return nil // etcd already took the key with it
	}
	return err
}

// claim compares and swaps, so a registration that comes between is judged too.
func (c *Cluster) claim(ctx context.Context, reg *registration, lease clientv3.LeaseID) error {
	id := reg.id
	key := c.key(id.Name)
	for {
		resp, err := c.kv.Get(ctx, key)
		if err != nil {
			return fmt.Errorf("procetcd: register %v: %w", id, err)
		}
		var rev int64 // an absent key's ModRevision compares as 0
		if len(resp.Kvs) > 0 {
			kv := resp.Kvs[0]
			if r, err := decode(id.Name, kv.Value); err == nil {
				if r.Incarnation > id.Incarnation {
					return fmt.Errorf("%w: %v, and this node is %v", ErrSuperseded,
						proc.NodeID{Name: id.Name, Incarnation: r.Incarnation}, id)
				}
				if reg.lease != 0 && r.Incarnation == id.Incarnation && kv.Lease != int64(reg.lease) {
					return errReplaced
				}
			}
			rev = kv.ModRevision
		}
		unchanged := clientv3.Compare(clientv3.ModRevision(key), "=", rev)
		put := clientv3.OpPut(key, string(reg.value), clientv3.WithLease(lease))
		txn, err := c.kv.Txn(ctx).If(unchanged).Then(put).Commit()
		if err != nil {
			reg.pending = lease // etcd may have committed the put
			return fmt.Errorf("procetcd: register %v: %w", id, err)
		}
		if txn.Succeeded {
			return nil
		}
	}
}

// keep registers again on losing a lease, unless the registration was replaced.
func (c *Cluster) keep(ctx context.Context, r *registration, done chan<- struct{}) {
	defer close(done)
	id := r.id
	for {
		err := c.alive(ctx, r.lease)
		// Not lost when the withdraw or the client's Close ended it.
		if ctx.Err() == nil && !isClosed(c.closed) {
			c.log.Warn("lease lost", "node", id.String(), "err", err)
		}
		// The lost lease stays for a withdraw to revoke meanwhile: etcd may
		// hold it yet, and the key, when the client gave up first.
		for {
			select {
			case <-ctx.Done():
				return
			case <-c.closed:
				c.log.Error("the etcd client is closed, not registering again", "node", id.String())
				return
			case <-time.After(c.retry):
			}
			err := c.publish(ctx, r)
			if err == nil {
				break
			}
			if errors.Is(err, ErrSuperseded) || errors.Is(err, errReplaced) {
				c.log.Error("registration replaced, not registering again", "node", id.String(), "err", err)
				r.lease = 0
				return
			}
			c.log.Warn("registering again failed", "node", id.String(), "err", err)
		}
	}
}

// alive keeps lease alive until ctx ends, the client closes or the lease is lost.
// clientv3 closes the channel when etcd ends the lease or misses its
// deadline: the granted TTL after the last answer, the client's dial timeout
// and a second for the first, or 5s without one.
func (c *Cluster) alive(ctx context.Context, lease clientv3.LeaseID) error {
	answers, err := c.lease.KeepAlive(ctx, lease)
	if err != nil {
		return err
	}
	for {
		select {
		case <-c.closed:
			return nil // Close can race the start of the first keepalive loop.
		case _, ok := <-answers:
			if !ok {
				return errors.New("the lease ended")
			}
		}
	}
}

// Watch reports every registered node as up, then follows the prefix: a new
// or replaced key is a member up, a deleted one (a withdrawn or expired
// lease) a member down. If the watch breaks (its history compacted, say: the
// client resumes it through a reconnect), it lists the members again after
// the retry interval, and again after each list that fails, and reports what
// changed in between: a node gone, deleted and recreated, or of another
// incarnation, down; a node whose record was put since, up. A record that
// cannot be read, or that names another node than its key, is skipped,
// and a node whose record becomes one is reported down. Once the etcd
// client is closed it lists nothing again, and closes the channel when
// ctx is done.
func (c *Cluster) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	known, rev, err := c.list(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan proc.MemberEvent)
	go c.follow(ctx, known, rev, out)
	return out, nil
}

func (c *Cluster) follow(ctx context.Context, known map[string]listed, rev int64, out chan<- proc.MemberEvent) {
	defer close(out)
	emit := func(m proc.Member, up bool) bool {
		select {
		case out <- proc.MemberEvent{Member: m, Up: up}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for _, name := range slices.Sorted(maps.Keys(known)) {
		if !emit(known[name].member, true) {
			return
		}
	}
	for {
		for resp := range c.watcher.Watch(clientv3.WithRequireLeader(ctx), c.prefix,
			clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
			if err := resp.Err(); err != nil {
				c.log.Warn("watch broken", "err", err)
				break
			}
			for _, ev := range resp.Events {
				name := strings.TrimPrefix(string(ev.Kv.Key), c.prefix)
				if ev.Type == clientv3.EventTypePut {
					r, err := decode(name, ev.Kv.Value)
					if err != nil {
						c.log.Warn("skipping member", "key", string(ev.Kv.Key), "err", err)
						// A node whose record no longer reads has left, as a
						// list would find.
						if l, ok := known[name]; ok {
							delete(known, name)
							if !emit(l.member, false) {
								return
							}
						}
						continue
					}
					known[name] = listed{r.member(), ev.Kv.ModRevision, ev.Kv.CreateRevision}
					if !emit(known[name].member, true) {
						return
					}
					continue
				}
				l, ok := known[name]
				if !ok {
					continue // never reported up, or reported down already
				}
				delete(known, name)
				if !emit(l.member, false) {
					return
				}
			}
		}
		// The watch ended: take a fresh snapshot and report the difference.
		for {
			select {
			case <-ctx.Done():
				return
			case <-c.closed:
				c.log.Error("the etcd client is closed, no more member events")
				<-ctx.Done()
				return
			case <-time.After(c.retry):
			}
			now, nrev, err := c.list(ctx)
			if err != nil {
				c.log.Warn("listing members failed", "err", err)
				continue
			}
			for _, name := range slices.Sorted(maps.Keys(known)) {
				old := known[name]
				if l, ok := now[name]; !ok || l.created != old.created || l.member.Incarnation != old.member.Incarnation {
					if !emit(old.member, false) {
						return
					}
				}
			}
			// What the watch would have reported up: every record put since.
			for _, name := range slices.Sorted(maps.Keys(now)) {
				if l, ok := known[name]; !ok || l.rev != now[name].rev {
					if !emit(now[name].member, true) {
						return
					}
				}
			}
			known, rev = now, nrev
			break
		}
	}
}
