package procetcd

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/metadata"

	"braid.services/proc"
)

// These tests reach the paths a healthy etcd never takes, through fakes
// wrapped around a real client.

var errInjected = errors.New("injected")

type faultKV struct {
	clientv3.KV
	failGets  atomic.Int32 // fail this many Gets
	failTxn   atomic.Int32 // fail this many Txn commits, before between runs
	loseReply atomic.Bool  // fail after the next successful commit
	mu        sync.Mutex
	txnErr    error  // fails every Txn while set; guarded by mu
	between   func() // runs before the next Txn commits; guarded by mu
}

func (f *faultKV) failTxns(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txnErr = err
}

func (f *faultKV) beforeNextTxn(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.between = fn
}

func (f *faultKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if f.failGets.Add(-1) >= 0 {
		return nil, errInjected
	}
	return f.KV.Get(ctx, key, opts...)
}

func (f *faultKV) Txn(ctx context.Context) clientv3.Txn { return &faultTxn{f.KV.Txn(ctx), f} }

type faultTxn struct {
	clientv3.Txn
	kv *faultKV
}

func (t *faultTxn) If(cs ...clientv3.Cmp) clientv3.Txn   { t.Txn = t.Txn.If(cs...); return t }
func (t *faultTxn) Then(ops ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Then(ops...); return t }
func (t *faultTxn) Else(ops ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Else(ops...); return t }

func (t *faultTxn) Commit() (*clientv3.TxnResponse, error) {
	if t.kv.failTxn.Add(-1) >= 0 {
		return nil, errInjected
	}
	t.kv.mu.Lock()
	err, f := t.kv.txnErr, t.kv.between
	if err == nil {
		t.kv.between = nil
	}
	t.kv.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if f != nil {
		f()
	}
	resp, err := t.Txn.Commit()
	if err == nil && resp.Succeeded && t.kv.loseReply.Swap(false) {
		return nil, errInjected
	}
	return resp, err
}

type faultLease struct {
	clientv3.Lease
	grants     atomic.Int32
	failGrants atomic.Int32                          // fail this many Grants
	failKeeps  atomic.Int32                          // fail this many KeepAlives
	answers    chan *clientv3.LeaseKeepAliveResponse // if set, stays open across Close
	// keepFailed, if set, runs as a KeepAlive fails: a test arms through it
	// what keep meets next, before keep can reach it. Set it while no keep
	// of the Cluster runs.
	keepFailed  func()
	revoked     atomic.Int32
	failRevokes atomic.Int32 // fail this many Revokes, with revokeErr
	revokeErr   error        // errInjected if nil; set while nothing revokes
	// hang has Revoke wait for ctx, as clientv3's does when etcd is out of
	// reach, closing hanging first.
	hang    atomic.Bool
	hanging chan struct{}
}

func (f *faultLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	f.grants.Add(1)
	if f.failGrants.Add(-1) >= 0 {
		return nil, errInjected
	}
	return f.Lease.Grant(ctx, ttl)
}

func (f *faultLease) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	if f.failKeeps.Add(-1) >= 0 {
		if f.keepFailed != nil {
			f.keepFailed()
		}
		return nil, errInjected
	}
	if f.answers != nil {
		return f.answers, nil
	}
	return f.Lease.KeepAlive(ctx, id)
}

func (f *faultLease) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	f.revoked.Add(1)
	if f.failRevokes.Add(-1) >= 0 {
		return nil, cmp.Or(f.revokeErr, errInjected)
	}
	if f.hang.Load() {
		close(f.hanging)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.Lease.Revoke(ctx, id)
}

// scriptedWatcher hands out a channel the test controls for the first
// Watch, then the real watcher.
type scriptedWatcher struct {
	clientv3.Watcher
	mu             sync.Mutex
	first          chan clientv3.WatchResponse
	requiresLeader bool
}

func (s *scriptedWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.first != nil {
		ch := s.first
		md, _ := metadata.FromOutgoingContext(ctx)
		s.requiresLeader = slices.Contains(md.Get(rpctypes.MetadataRequireLeaderKey), rpctypes.MetadataHasLeader)
		s.first = nil
		return ch
	}
	return s.Watcher.Watch(ctx, key, opts...)
}

type env struct {
	cli     *clientv3.Client
	kv      *faultKV
	lease   *faultLease
	watcher *scriptedWatcher
	c       *Cluster
}

func setup(t *testing.T) env {
	cli := startEtcd(t)
	e := env{cli: cli, kv: &faultKV{KV: cli}, lease: &faultLease{Lease: cli}, watcher: &scriptedWatcher{Watcher: cli}}
	e.c = New(cli, "/x", WithRetry(5*time.Millisecond), WithLogger(slog.New(slog.DiscardHandler)))
	e.c.kv, e.c.lease, e.c.watcher = e.kv, e.lease, e.watcher
	return e
}

// Guards I11.
func TestEtcdErrorsSurface(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.kv.failGets.Store(2)
	if _, err := e.c.Resolve(t.Context(), "a"); !errors.Is(err, errInjected) {
		t.Fatalf("Resolve: %v", err)
	}
	if _, err := e.c.Watch(t.Context()); !errors.Is(err, errInjected) {
		t.Fatalf("Watch: %v", err)
	}
	e.lease.failGrants.Store(1)
	if _, err := e.c.Register(t.Context(), proc.NodeID{Name: "a"}, "a:1", nil); !errors.Is(err, errInjected) {
		t.Fatalf("Register (grant): %v", err)
	}
	e.kv.failTxns(errInjected)
	if _, err := e.c.Register(t.Context(), proc.NodeID{Name: "a"}, "a:1", nil); !errors.Is(err, errInjected) {
		t.Fatalf("Register (txn): %v", err)
	}
	if e.lease.revoked.Load() != 1 {
		t.Fatal("the lease of a failed put was not revoked")
	}
	e.kv.failTxns(nil)
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	e.lease.failRevokes.Store(1)
	if err := withdraw(t.Context()); !errors.Is(err, errInjected) {
		t.Fatalf("withdraw: %v", err)
	}
	e.kv.failGets.Store(1)
	if _, err := e.c.Register(t.Context(), proc.NodeID{Name: "a"}, "a:1", nil); !errors.Is(err, errInjected) {
		t.Fatalf("Register (get): %v", err)
	}
}

// Guards I11.
func TestRegisterCleanupRespectsCancellation(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.kv.failTxn.Store(1)
	e.lease.hanging = make(chan struct{})
	e.lease.hang.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := e.c.Register(ctx, proc.NodeID{Name: "a"}, "a:1", nil)
		result <- err
	}()
	select {
	case <-e.lease.hanging:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup never started")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, errInjected) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Register waited for cleanup after cancellation")
	}
}

// A registration that comes in between claim's read and its write is judged
// too, whether the key was there or not: a newer incarnation's stays, an
// older one's is replaced. So is a record that cannot be read, or that
// names another node.
// Guards I01.
func TestClaimJudgesARegistrationThatCameMeanwhile(t *testing.T) {
	t.Parallel()
	e := setup(t)
	register := func(inc uint64) error {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		withdraw, err := e.c.Register(ctx, proc.NodeID{Name: "b", Incarnation: inc}, "b", nil)
		if err == nil {
			t.Cleanup(func() { _ = withdraw(context.Background()) })
		}
		return err
	}
	registered := func() uint64 {
		t.Helper()
		resp, err := e.cli.Get(t.Context(), "/x/nodes/b")
		if err != nil || len(resp.Kvs) != 1 {
			t.Fatal(resp, err)
		}
		m, _ := decode("b", resp.Kvs[0].Value)
		return m.Incarnation
	}
	put := func(inc uint64) func() {
		return func() { _, _ = e.cli.Put(t.Context(), "/x/nodes/b", fmt.Sprintf(`{"name":"b","incarnation":%d}`, inc)) }
	}
	e.kv.beforeNextTxn(put(2))
	if err := register(1); !errors.Is(err, ErrSuperseded) || err.Error() != ErrSuperseded.Error()+": b#2, and this node is b#1" {
		t.Fatalf("got %v", err)
	}
	e.kv.beforeNextTxn(put(1))
	if err := register(3); err != nil || registered() != 3 {
		t.Fatal(err, registered())
	}
	e.kv.beforeNextTxn(put(5))
	if err := register(4); !errors.Is(err, ErrSuperseded) || registered() != 5 {
		t.Fatal(err, registered())
	}
	if _, err := e.cli.Put(t.Context(), "/x/nodes/b", "garbage"); err != nil {
		t.Fatal(err)
	}
	if err := register(1); err != nil || registered() != 1 {
		t.Fatal(err, registered())
	}
	if _, err := e.cli.Put(t.Context(), "/x/nodes/b", `{"name":"c","incarnation":9}`); err != nil {
		t.Fatal(err)
	}
	if err := register(2); err != nil || registered() != 2 {
		t.Fatal(err, registered())
	}
}

// withdraw waits for keep no longer than its ctx: keep may be revoking the
// lease of a registration etcd did not answer, which could take the TTL.
// Guards I05.
func TestWithdrawDoesNotWaitOutKeepsCleanup(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.lease.hanging = make(chan struct{})
	e.lease.hang.Store(true)
	// KeepAlive fails at once; keep's next registration fails then, and it
	// revokes that registration's lease, which hangs.
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = func() { e.kv.failGets.Store(1 << 20) }
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	<-e.lease.hanging
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := withdraw(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
}

// An instance that lost its lease, and finds a newer incarnation registered
// when it comes back, stops registering.
// Guards I02, I05.
func TestKeepStopsWhenANewerIncarnationIsRegistered(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.c.ttl = 3 // keep finds the revoked lease at its next keepalive, a third of this
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, _ := e.cli.Get(t.Context(), "/x/nodes/b")
	old := clientv3.LeaseID(resp.Kvs[0].Lease)
	if _, err := e.cli.Put(t.Context(), "/x/nodes/b", `{"name":"b","incarnation":2}`); err != nil {
		t.Fatal(err)
	}
	grants, revoked := e.lease.grants.Load(), e.lease.revoked.Load()
	if _, err := e.cli.Revoke(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	// keep registers again, finds b#2, and revokes the lease it was granted.
	deadline := time.Now().Add(10 * time.Second)
	for e.lease.grants.Load() == grants || e.lease.revoked.Load() == revoked {
		if time.Now().After(deadline) {
			t.Fatal("never tried to register again")
		}
		time.Sleep(time.Millisecond)
	}
	// Fifty retry intervals: room for several registrations, each a few
	// round trips to etcd, had keep gone on.
	time.Sleep(250 * time.Millisecond)
	if n := e.lease.grants.Load() - grants; n != 1 {
		t.Fatalf("tried %d times", n)
	}
	if resp, _ := e.cli.Get(t.Context(), "/x/nodes/b"); string(resp.Kvs[0].Value) != `{"name":"b","incarnation":2}` {
		t.Fatalf("took the name back: %s", resp.Kvs[0].Value)
	}
	// Nothing is published: nothing to withdraw.
	revoked = e.lease.revoked.Load()
	if err := withdraw(t.Context()); err != nil || e.lease.revoked.Load() != revoked {
		t.Fatalf("withdraw: %v, and %d revoked", err, e.lease.revoked.Load()-revoked)
	}
}

// Close can race the start of clientv3's first keepalive loop.
// Guards I15.
func TestClosedClientStopsKeepWithOpenChannel(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.lease.answers = make(chan *clientv3.LeaseKeepAliveResponse)
	defer close(e.lease.answers)
	done := make(chan struct{})
	go e.c.keep(t.Context(), &registration{lease: 1}, done)
	_ = e.cli.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("keep waited for the response channel after Close")
	}
}

// A withdraw while keep registers again revokes the lease that was lost:
// etcd may hold it yet, and the key under it, when the client gave up on
// it first.
// Guards I05.
func TestWithdrawWhileRegisteringAgain(t *testing.T) {
	t.Parallel()
	e := setup(t)
	// The lease is lost to the client at once, and etcd keeps it; registering
	// again fails, and keeps trying.
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = func() { e.lease.failGrants.Store(1 << 20) }
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for e.lease.grants.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("never tried to register again")
		}
		time.Sleep(time.Millisecond)
	}
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if resp, _ := e.cli.Get(t.Context(), "/x/nodes/b"); len(resp.Kvs) != 0 {
		t.Fatalf("withdrawn, and still registered: %v", resp.Kvs)
	}
}

// Lose the reply to a recovery put, leaving either lease holding the key.
func lostReply(t *testing.T, e env, committed bool) func(context.Context) error {
	t.Helper()
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = func() {
		if committed {
			e.kv.loseReply.Store(true)
		} else {
			e.kv.failTxn.Store(1)
		}
		e.lease.failRevokes.Store(1 << 20)
	}
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for e.lease.revoked.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("never retried cleanup of the uncertain lease")
		}
		time.Sleep(time.Millisecond)
	}
	if n := e.lease.grants.Load(); n != 2 {
		t.Fatalf("granted %d leases before cleanup", n)
	}
	return withdraw
}

// Guards I05.
func TestWithdrawAfterLostReply(t *testing.T) {
	t.Parallel()
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			t.Parallel()
			e := setup(t)
			withdraw := lostReply(t, e, committed)
			if err := withdraw(t.Context()); !errors.Is(err, errInjected) {
				t.Fatalf("withdraw: %v", err)
			}
			e.lease.failRevokes.Store(0)
			if err := withdraw(t.Context()); err != nil {
				t.Fatal(err)
			}
			if addr, err := e.c.Resolve(t.Context(), "b"); !errors.Is(err, ErrNotRegistered) {
				t.Fatalf("withdrawn, and still registered: %q, %v", addr, err)
			}
		})
	}
}

// Guards I03.
func TestKeepAfterLostReply(t *testing.T) {
	t.Parallel()
	e := setup(t)
	withdraw := lostReply(t, e, true)
	before, err := e.cli.Get(t.Context(), "/x/nodes/b")
	if err != nil || len(before.Kvs) != 1 {
		t.Fatal(before, err)
	}
	// After cleanup, an older incarnation races the next put.
	e.kv.beforeNextTxn(func() {
		if _, err := e.cli.Put(t.Context(), "/x/nodes/b", `{"name":"b","incarnation":0}`); err != nil {
			t.Error(err)
		}
	})
	e.lease.failRevokes.Store(0)
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := e.cli.Get(t.Context(), "/x/nodes/b")
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Kvs) == 1 && resp.Kvs[0].Lease != 0 && resp.Kvs[0].Lease != before.Kvs[0].Lease {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never registered after cleanup")
		}
		time.Sleep(time.Millisecond)
	}
	revoked := e.lease.revoked.Load()
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := e.lease.revoked.Load() - revoked; n != 1 {
		t.Fatalf("withdraw revoked %d leases after cleanup", n)
	}
}

// Guards I03, I04.
func TestKeepRegistersAgainThroughFailures(t *testing.T) {
	t.Parallel()
	e := setup(t)
	// KeepAlive fails at once, then a grant fails, then a put.
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = func() {
		e.lease.failGrants.Store(1)
		e.kv.failTxn.Store(1)
	}
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second) // well before the TTL, 10s
	for {
		resp, _ := e.cli.Get(t.Context(), "/x/nodes/a")
		if len(resp.Kvs) == 1 && resp.Kvs[0].Version == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never registered again")
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(40 * e.c.retry)
	if n := e.lease.grants.Load(); n != 4 {
		t.Fatalf("granted %d leases, want the first, the two tries that failed and the last", n)
	}
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := e.lease.revoked.Load(); n != 2 {
		t.Fatalf("revoked %d leases, want the failed put's and the last", n)
	}
	// Withdrawn while waiting to register again: it stops waiting.
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = nil
	e.c.retry = time.Hour
	withdraw, err = e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Withdrawn while registering again keeps failing.
	e.c.retry = 5 * time.Millisecond
	e.lease.failKeeps.Store(1)
	e.lease.keepFailed = func() { e.lease.failGrants.Store(1 << 20) }
	withdraw, err = e.c.Register(t.Context(), proc.NodeID{Name: "c", Incarnation: 1}, "c:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	_ = withdraw(t.Context())
}

// The list after a broken watch is judged against what the watch reported,
// its puts and deletes included, and the watch then resumes from it: what
// comes and goes after it is reported, though no list would see it.
// Guards I07.
func TestWatchListsAgainFromWhatItFollowed(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.c.retry = 300 * time.Millisecond
	first := make(chan clientv3.WatchResponse)
	e.watcher.first = first
	events, err := e.c.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	expect := func(want ...proc.MemberEvent) {
		t.Helper()
		for _, w := range want {
			if ev := next(t, events); !reflect.DeepEqual(ev, w) {
				t.Fatalf("got %+v, want %+v", ev, w)
			}
		}
	}
	b1 := proc.Member{Name: "b", Incarnation: 1}
	c1 := proc.Member{Name: "c", Incarnation: 1}
	d1 := proc.Member{Name: "d", Incarnation: 1}
	e1 := proc.Member{Name: "e", Incarnation: 1}
	h1 := proc.Member{Name: "h", Incarnation: 1}
	wb, _ := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	wc, _ := e.c.Register(t.Context(), proc.NodeID{Name: "c", Incarnation: 1}, "c:1", nil)
	we, _ := e.c.Register(t.Context(), proc.NodeID{Name: "e", Incarnation: 1}, "e:1", nil)
	wh, _ := e.c.Register(t.Context(), proc.NodeID{Name: "h", Incarnation: 1}, "h:1", nil)
	defer func() { _ = wh(t.Context()) }()
	b, _ := e.cli.Get(t.Context(), "/x/nodes/b")
	c, _ := e.cli.Get(t.Context(), "/x/nodes/c")
	ee, _ := e.cli.Get(t.Context(), "/x/nodes/e")
	h, _ := e.cli.Get(t.Context(), "/x/nodes/h")
	// The scripted watch reports b, c, e and h coming, then b going, and e's
	// record overwritten with one that does not read.
	first <- clientv3.WatchResponse{Events: []*clientv3.Event{
		{Type: clientv3.EventTypePut, Kv: b.Kvs[0]},
		{Type: clientv3.EventTypePut, Kv: c.Kvs[0]},
		{Type: clientv3.EventTypePut, Kv: ee.Kvs[0]},
		{Type: clientv3.EventTypePut, Kv: h.Kvs[0]},
	}}
	expect(proc.MemberEvent{Member: b1, Up: true}, proc.MemberEvent{Member: c1, Up: true}, proc.MemberEvent{Member: e1, Up: true}, proc.MemberEvent{Member: h1, Up: true})
	_ = wb(t.Context())
	_ = we(t.Context())
	first <- clientv3.WatchResponse{Events: []*clientv3.Event{
		{Type: clientv3.EventTypeDelete, Kv: b.Kvs[0], PrevKv: b.Kvs[0]},
		{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{Key: ee.Kvs[0].Key, Value: []byte("{")}},
	}}
	expect(proc.MemberEvent{Member: b1}, proc.MemberEvent{Member: e1})
	// While it is broken, c leaves: the list reports c down, and b and e
	// not again, nor h, whose record is as the watch found it.
	_ = wc(t.Context())
	first <- clientv3.WatchResponse{CompactRevision: 1}
	expect(proc.MemberEvent{Member: c1})
	// Then d comes and goes within a retry interval: the watch reports it.
	wd, _ := e.c.Register(t.Context(), proc.NodeID{Name: "d", Incarnation: 1}, "d:1", nil)
	_ = wd(t.Context())
	expect(proc.MemberEvent{Member: d1, Up: true}, proc.MemberEvent{Member: d1})
}

// proxy forwards connections to an address until cut, which closes them
// and refuses new ones until restore.
type proxy struct {
	ln    net.Listener
	to    string
	mu    sync.Mutex
	down  bool       // guarded by mu
	conns []net.Conn // guarded by mu
}

func newProxy(t *testing.T, to string) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, to: to}
	t.Cleanup(func() {
		_ = ln.Close()
		p.cut()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(c)
		}
	}()
	return p
}

func (p *proxy) forward(c net.Conn) {
	p.mu.Lock()
	to, err := net.Conn(nil), errors.New("cut")
	if !p.down {
		to, err = net.Dial("tcp", p.to)
	}
	if err != nil {
		p.mu.Unlock()
		_ = c.Close()
		return
	}
	p.conns = append(p.conns, c, to)
	p.mu.Unlock()
	go func() {
		_, _ = io.Copy(to, c)
		_ = to.Close()
	}()
	_, _ = io.Copy(c, to)
	_ = c.Close()
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func (p *proxy) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}

// A lease whose keepalives go unanswered, etcd being out of reach, is taken
// as lost once its TTL runs out, before etcd is back; the node registers
// again under a new lease when it is.
// Guards I04.
func TestUnansweredKeepalivesRegisterAgain(t *testing.T) {
	t.Parallel()
	cli := startEtcd(t)
	p := newProxy(t, strings.TrimPrefix(cli.Endpoints()[0], "http://"))
	through, err := clientv3.New(clientv3.Config{Endpoints: []string{"http://" + p.ln.Addr().String()}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = through.Close() })
	lease := &faultLease{Lease: through}
	c := New(through, "/u", WithTTL(2*time.Second), WithRetry(50*time.Millisecond), WithLogger(slog.New(slog.DiscardHandler)))
	c.lease = lease
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Bounded: the proxy may still be cut.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = withdraw(ctx)
	})
	resp, _ := cli.Get(t.Context(), "/u/nodes/a")
	first := resp.Kvs[0].Lease
	p.cut()
	// keep tries to register again, which it does only once the lease is
	// lost, with no answer from etcd to say so.
	deadline := time.Now().Add(10 * time.Second)
	for lease.grants.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the lease was never taken as lost")
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.restore()
	deadline = time.Now().Add(20 * time.Second)
	for {
		resp, _ := cli.Get(t.Context(), "/u/nodes/a")
		if len(resp.Kvs) == 1 && resp.Kvs[0].Lease != first {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never registered again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The withdraw revokes the lease keep holds, once: one whose revoke failed
// may be called again, and a lease etcd ended already counts as revoked.
// Guards I05.
func TestWithdrawRevokesOnce(t *testing.T) {
	t.Parallel()
	e := setup(t)
	withdraw, err := e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	e.lease.failRevokes.Store(1)
	if err := withdraw(t.Context()); !errors.Is(err, errInjected) {
		t.Fatalf("withdraw: %v", err)
	}
	for range 2 {
		if err := withdraw(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 32 {
		if err := withdraw(ctx); err != nil {
			t.Fatalf("withdraw after success: %v", err)
		}
	}
	if n := e.lease.revoked.Load(); n != 2 {
		t.Fatalf("revoked %d times, want 2: the failed one and the next", n)
	}
	if resp, _ := e.cli.Get(t.Context(), "/x/nodes/a"); len(resp.Kvs) != 0 {
		t.Fatalf("withdrawn, and still registered: %v", resp.Kvs)
	}
	withdraw, err = e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	e.lease.revokeErr = rpctypes.ErrLeaseNotFound
	e.lease.failRevokes.Store(1)
	if err := withdraw(t.Context()); err != nil {
		t.Fatalf("withdraw of a lease etcd ended: %v", err)
	}
}

// Options of zero or less keep the defaults.
// Guards I13.
func TestOptionsBelowOneKeepTheDefaults(t *testing.T) {
	t.Parallel()
	cli := clientv3.NewCtxClient(t.Context())
	for _, d := range []time.Duration{0, -time.Second} {
		if c := New(cli, "/", WithTTL(d), WithRetry(d)); c.ttl != 10 || c.retry != time.Second {
			t.Errorf("WithTTL(%v), WithRetry(%v): TTL %ds, retry %v", d, d, c.ttl, c.retry)
		}
	}
}

// Guards I07.
func TestWatchRecoversFromABrokenWatch(t *testing.T) {
	t.Parallel()
	e := setup(t)
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	wb, _ := e.c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	we, _ := e.c.Register(t.Context(), proc.NodeID{Name: "e", Incarnation: 1}, "e:1", map[string]string{"zone": "a"})
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "f", Incarnation: 1}, "f:1", nil)
	first := make(chan clientv3.WatchResponse)
	e.watcher.first = first
	events, err := e.c.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		next(t, events)
	}
	// While the watch sees nothing: b leaves, a restarts, c joins, e
	// leaves and returns in another zone, and f overwrites its record.
	_ = wb(t.Context())
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 2}, "a:2", nil)
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "c", Incarnation: 1}, "c:1", nil)
	_ = we(t.Context())
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "e", Incarnation: 1}, "e:1", map[string]string{"zone": "b"})
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "f", Incarnation: 1}, "f:1", nil)
	// The watch breaks; the first attempt to list again fails too.
	e.kv.failGets.Store(1)
	first <- clientv3.WatchResponse{CompactRevision: 1}
	if !e.watcher.requiresLeader {
		t.Error("watch can stall on a member isolated from the leader")
	}
	want := []proc.MemberEvent{
		{Member: proc.Member{Name: "a", Incarnation: 1}},
		{Member: proc.Member{Name: "b", Incarnation: 1}},
		{Member: proc.Member{Name: "e", Incarnation: 1, Metadata: map[string]string{"zone": "a"}}},
		{Member: proc.Member{Name: "a", Incarnation: 2}, Up: true},
		{Member: proc.Member{Name: "c", Incarnation: 1}, Up: true},
		{Member: proc.Member{Name: "e", Incarnation: 1, Metadata: map[string]string{"zone": "b"}}, Up: true},
		{Member: proc.Member{Name: "f", Incarnation: 1}, Up: true},
	}
	for _, w := range want {
		if ev := next(t, events); !reflect.DeepEqual(ev, w) {
			t.Fatalf("got %+v, want %+v", ev, w)
		}
	}
	// And it follows the real watch from there.
	_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "d", Incarnation: 1}, "d:1", nil)
	if ev := next(t, events); !ev.Up || ev.Member.Name != "d" {
		t.Fatalf("%+v", ev)
	}
}

// watch is Watch, with a channel closed when follow returns, which a test
// can wait on without reading what follow sends.
func watch(t *testing.T, e env, ctx context.Context) (<-chan proc.MemberEvent, <-chan struct{}) {
	t.Helper()
	known, rev, err := e.c.list(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out, stopped := make(chan proc.MemberEvent), make(chan struct{})
	go func() {
		defer close(stopped)
		e.c.follow(ctx, known, rev, out)
	}()
	return out, stopped
}

// Wherever follow waits, sending or listing again, it returns once the
// watch's ctx ends, though nobody reads what it sends.
// Guards I08.
func TestWatchStopsWhenNobodyReads(t *testing.T) {
	t.Parallel()
	stages := []struct {
		name string
		run  func(t *testing.T, e env, ctx context.Context) <-chan struct{}
	}{
		{"snapshot", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			_, stopped := watch(t, e, ctx)
			return stopped
		}},
		{"put", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			_, stopped := watch(t, e, ctx)
			_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			return stopped
		}},
		{"delete", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			w, _ := e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			ev, stopped := watch(t, e, ctx)
			next(t, ev)
			_ = w(t.Context())
			return stopped
		}},
		{"unreadable", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			ev, stopped := watch(t, e, ctx)
			next(t, ev)
			_, _ = e.cli.Put(t.Context(), "/x/nodes/a", "{")
			return stopped
		}},
		{"relist down", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			w, _ := e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			first := make(chan clientv3.WatchResponse, 1)
			e.watcher.first = first
			ev, stopped := watch(t, e, ctx)
			next(t, ev)
			_ = w(t.Context())
			first <- clientv3.WatchResponse{CompactRevision: 1}
			return stopped
		}},
		{"relist up", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			first := make(chan clientv3.WatchResponse, 1)
			e.watcher.first = first
			_, stopped := watch(t, e, ctx)
			_, _ = e.c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
			first <- clientv3.WatchResponse{CompactRevision: 1}
			return stopped
		}},
		{"waiting to list again", func(t *testing.T, e env, ctx context.Context) <-chan struct{} {
			e.c.retry = time.Hour
			first := make(chan clientv3.WatchResponse, 1)
			e.watcher.first = first
			_, stopped := watch(t, e, ctx)
			first <- clientv3.WatchResponse{CompactRevision: 1}
			return stopped
		}},
	}
	for _, st := range stages {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			e := setup(t)
			ctx, cancel := context.WithCancel(t.Context())
			stopped := st.run(t, e, ctx)
			// Let follow block where the stage leads it: a relist stage
			// breaks, waits a retry interval and lists first.
			time.Sleep(250 * time.Millisecond)
			cancel()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("follow did not stop")
			}
		})
	}
}
