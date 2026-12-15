package procetcd_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	procetcd "braid.services/etcd"
	"braid.services/proc"
)

// Guards I05, I09.
func TestRegisterAndResolve(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	c := procetcd.New(cli, "/test/", procetcd.WithTTL(5*time.Second))
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 7}, "10.0.0.1:9000", nil)
	if err != nil {
		t.Fatal(err)
	}
	if addr, err := c.Resolve(t.Context(), "a"); err != nil || addr != "10.0.0.1:9000" {
		t.Fatalf("%q %v", addr, err)
	}
	if _, err := c.Resolve(t.Context(), "nobody"); !errors.Is(err, procetcd.ErrNotRegistered) {
		t.Fatalf("got %v", err)
	}
	// Records it cannot answer for: one that is not JSON, one with a field
	// it cannot read, one that names another node, and one without an
	// address.
	for key, value := range map[string]string{
		"garbage": "{not json",
		"typo":    `{"name":"typo","addr":"typo:1","incarnation":"one"}`,
		"other":   `{"name":"b","incarnation":1,"addr":"b:1"}`,
		"b":       `{"name":"b","incarnation":1}`,
	} {
		if _, err := cli.Put(t.Context(), "/test/nodes/"+key, value); err != nil {
			t.Fatal(err)
		}
	}
	for name, want := range map[string]string{"garbage": "bad record", "typo": "bad record", "other": `names "b"`, "b": "without an address"} {
		if _, err := c.Resolve(t.Context(), name); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Resolve(%q): %v, want %q", name, err, want)
		}
	}
	// Withdrawing removes the key at once, and a second withdraw does
	// nothing.
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Resolve(t.Context(), "a"); !errors.Is(err, procetcd.ErrNotRegistered) {
		t.Fatalf("still registered: %v", err)
	}
	if err := withdraw(t.Context()); err != nil {
		t.Fatalf("second withdraw: %v", err)
	}
}

// Register refuses a node peers could not find by its record, and
// publishes nothing for it.
// Guards I14.
func TestRegisterRefusesWhatPeersCouldNotFind(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	c := procetcd.New(cli, "/f")
	for _, tc := range []struct {
		id       proc.NodeID
		addr     string
		metadata map[string]string
	}{
		{proc.NodeID{Incarnation: 1}, "a:1", nil},                                          // no name
		{proc.NodeID{Name: "a", Incarnation: 1}, "", nil},                                  // no address
		{proc.NodeID{Name: "a\xff", Incarnation: 1}, "a:1", nil},                           // a name JSON cannot carry
		{proc.NodeID{Name: "a", Incarnation: 1}, "a\xff:1", nil},                           // an address it cannot
		{proc.NodeID{Name: "a", Incarnation: 1}, "a:1", map[string]string{"zone": "\xff"}}, // metadata it cannot
	} {
		if _, err := c.Register(t.Context(), tc.id, tc.addr, tc.metadata); err == nil {
			t.Errorf("registered %q at %q with %q", tc.id.Name, tc.addr, tc.metadata)
		}
	}
	if resp, err := cli.Get(t.Context(), "/f/", clientv3.WithPrefix()); err != nil || len(resp.Kvs) != 0 {
		t.Fatalf("published %v, %v", resp.Kvs, err)
	}
}

// Guards I06.
func TestWatch(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	c := procetcd.New(cli, "/w")
	_, _ = cli.Put(t.Context(), "/w/nodes/0", "{") // listed before a, and skipped
	_, _ = c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", map[string]string{"version": "1.2"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events, err := c.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The snapshot first.
	// The snapshot carries the metadata a node registered with.
	if ev := procetcd.Next(t, events); !ev.Up || !reflect.DeepEqual(ev.Member, proc.Member{Name: "a", Incarnation: 1, Metadata: map[string]string{"version": "1.2"}}) {
		t.Fatalf("%+v", ev)
	}
	wb, _ := c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if ev := procetcd.Next(t, events); !ev.Up || ev.Member.Name != "b" {
		t.Fatalf("%+v", ev)
	}
	// b stops: a down with its incarnation.
	_ = wb(t.Context())
	if ev := procetcd.Next(t, events); ev.Up || !reflect.DeepEqual(ev.Member, proc.Member{Name: "b", Incarnation: 1}) {
		t.Fatalf("%+v", ev)
	}
	// a restarts before its old lease expired: the new incarnation replaces it.
	wa2, _ := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 2}, "a:2", nil)
	if ev := procetcd.Next(t, events); !ev.Up || ev.Member.Incarnation != 2 {
		t.Fatalf("%+v", ev)
	}
	// Garbage is skipped, and deleting it reports nothing: it was never up.
	_, _ = cli.Put(t.Context(), "/w/nodes/junk", "{")
	_, _ = cli.Delete(t.Context(), "/w/nodes/junk")
	// One response with several events: each is reported, past one that
	// cannot be read and one that names another node.
	if _, err := cli.Txn(t.Context()).Then(
		clientv3.OpPut("/w/nodes/0junk", "{"),
		clientv3.OpPut("/w/nodes/0other", `{"name":"e","incarnation":1}`),
		clientv3.OpPut("/w/nodes/c", `{"name":"c","incarnation":1}`),
		clientv3.OpPut("/w/nodes/d", `{"name":"d","incarnation":1}`),
	).Commit(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"c", "d"} {
		if ev := procetcd.Next(t, events); !ev.Up || ev.Member.Name != name {
			t.Fatalf("%+v, want %s up", ev, name)
		}
	}
	// a registers again as it was, under a new lease: up again, which tells
	// proc to dial it at once.
	again, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 2}, "a:2", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = again(t.Context()) }()
	if ev := procetcd.Next(t, events); !ev.Up || ev.Member.Name != "a" || ev.Member.Incarnation != 2 {
		t.Fatalf("%+v, want a#2 up", ev)
	}
	// a's record is overwritten with one that names another node: a has
	// left, as a list would find.
	if _, err := cli.Put(t.Context(), "/w/nodes/a", `{"name":"e","incarnation":1}`); err != nil {
		t.Fatal(err)
	}
	if ev := procetcd.Next(t, events); ev.Up || ev.Member.Name != "a" || ev.Member.Incarnation != 2 {
		t.Fatalf("%+v, want a#2 down", ev)
	}
	// Deleting its key then reports nothing, a being down already, and the
	// events after it are reported.
	if _, err := cli.Txn(t.Context()).Then(
		clientv3.OpDelete("/w/nodes/a"),
		clientv3.OpPut("/w/nodes/g", `{"name":"g","incarnation":1}`),
	).Commit(); err != nil {
		t.Fatal(err)
	}
	if ev := procetcd.Next(t, events); !ev.Up || ev.Member.Name != "g" {
		t.Fatalf("%+v, want g up", ev)
	}
	_ = wa2(t.Context())
	cancel()
	for range events {
	}
}

// Guards I03.
func TestLostLeaseRegistersAgain(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	c := procetcd.New(cli, "/l", procetcd.WithRetry(10*time.Millisecond), procetcd.WithTTL(3*time.Second))
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = withdraw(context.Background()) })
	resp, _ := cli.Get(t.Context(), "/l/nodes/a")
	first := clientv3.LeaseID(resp.Kvs[0].Lease)
	// As if etcd had lost the lease: the key goes, then comes back.
	if _, err := cli.Revoke(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	var second clientv3.LeaseID
	for {
		resp, _ := cli.Get(t.Context(), "/l/nodes/a")
		if len(resp.Kvs) == 1 && clientv3.LeaseID(resp.Kvs[0].Lease) != first {
			second = clientv3.LeaseID(resp.Kvs[0].Lease)
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not registered again")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The new lease is kept, ten retry intervals on, and the withdraw
	// revokes it.
	time.Sleep(100 * time.Millisecond)
	if resp, _ := cli.Get(t.Context(), "/l/nodes/a"); len(resp.Kvs) != 1 || clientv3.LeaseID(resp.Kvs[0].Lease) != second {
		t.Fatalf("the key is %v, not under lease %x", resp.Kvs, second)
	}
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if resp, _ := cli.Get(t.Context(), "/l/nodes/a"); len(resp.Kvs) != 0 {
		t.Fatalf("withdrawn, and still registered: %v", resp.Kvs)
	}
}

// WithRetry sets the pause before registering again after a lost lease.
// Guards I03.
func TestWithRetryPausesBeforeRegisteringAgain(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	logs := make(logged, 16)
	c := procetcd.New(cli, "/p", procetcd.WithRetry(time.Hour), procetcd.WithTTL(3*time.Second), procetcd.WithLogger(slog.New(logs)))
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = withdraw(t.Context()) }()
	resp, _ := cli.Get(t.Context(), "/p/nodes/a")
	if _, err := cli.Revoke(t.Context(), clientv3.LeaseID(resp.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(10 * time.Second)
	for msg := ""; msg != "lease lost"; {
		select {
		case msg = <-logs:
		case <-deadline:
			t.Fatal("the lost lease was never noticed")
		}
	}
	time.Sleep(1500 * time.Millisecond) // past the default retry interval, 1s
	if resp, _ := cli.Get(t.Context(), "/p/nodes/a"); len(resp.Kvs) != 0 {
		t.Fatalf("registered again within the hour: %v", resp.Kvs)
	}
}

// A lease whose keepalives are answered is kept: the key stays under the
// lease it was registered with, and nothing is logged, the withdraw
// included.
// Guards I12.
func TestAnsweredKeepalivesKeepTheLease(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	logs := make(logged, 16)
	c := procetcd.New(cli, "/k", procetcd.WithTTL(3*time.Second), procetcd.WithLogger(slog.New(logs)))
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = withdraw(t.Context()) }()
	resp, _ := cli.Get(t.Context(), "/k/nodes/a")
	first := resp.Kvs[0].Lease
	time.Sleep(4 * time.Second) // past the TTL, through several keepalives
	if resp, _ := cli.Get(t.Context(), "/k/nodes/a"); len(resp.Kvs) != 1 || resp.Kvs[0].Lease != first {
		t.Fatalf("the key is %v, not under lease %x", resp.Kvs, first)
	}
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(logs) != 0 {
		t.Fatalf("logged %q", <-logs)
	}
}

// A lease's TTL is WithTTL's, rounded up to whole seconds.
// Guards I13.
func TestWithTTLRoundsUpToWholeSeconds(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	for _, tc := range []struct {
		ttl  time.Duration
		want int64
	}{{5 * time.Second, 5}, {4500 * time.Millisecond, 5}} {
		c := procetcd.New(cli, "/t", procetcd.WithTTL(tc.ttl))
		name := tc.ttl.String()
		withdraw, err := c.Register(t.Context(), proc.NodeID{Name: name, Incarnation: 1}, "a:1", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = withdraw(context.Background()) })
		resp, _ := cli.Get(t.Context(), "/t/nodes/"+name)
		lease, err := cli.TimeToLive(t.Context(), clientv3.LeaseID(resp.Kvs[0].Lease))
		if err != nil || lease.GrantedTTL != tc.want {
			t.Fatalf("WithTTL(%v) granted %+v, %v; want %ds", tc.ttl, lease, err, tc.want)
		}
	}
}

// Once its client is closed, a Cluster tries nothing again: keep stops,
// leaving the withdraw a lease it can no longer revoke, which it says, and
// the watch lists nothing again, and ends with its ctx. The lease was not
// lost, and keep does not say it was; the watch ended, which follow may say.
// Guards I15.
func TestClosedClientStopsTheRetries(t *testing.T) {
	t.Parallel()
	own, err := clientv3.New(clientv3.Config{Endpoints: procetcd.StartEtcd(t).Endpoints(), DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	logs := make(logged, 256)
	c := procetcd.New(own, "/z", procetcd.WithRetry(10*time.Millisecond), procetcd.WithLogger(slog.New(logs)))
	withdraw, err := c.Register(t.Context(), proc.NodeID{Name: "a", Incarnation: 1}, "a:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events, err := c.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	procetcd.Next(t, events)
	_ = own.Close()
	// Each loop says that it stops, and then, ten retry intervals on,
	// nothing more has been said, but for the watch ending.
	const keepStops, followStops = "the etcd client is closed, not registering again", "the etcd client is closed, no more member events"
	seen := map[string]int{}
	deadline := time.After(10 * time.Second)
	for seen[keepStops] == 0 || seen[followStops] == 0 {
		select {
		case msg := <-logs:
			seen[msg]++
		case <-deadline:
			t.Fatalf("logged %v", seen)
		}
	}
	time.Sleep(100 * time.Millisecond)
	for len(logs) > 0 {
		seen[<-logs]++
	}
	broken := seen["watch broken"]
	if len(seen) != 2+min(broken, 1) || seen[keepStops] != 1 || seen[followStops] != 1 || broken > 1 {
		t.Fatalf("logged %v", seen)
	}
	if err := withdraw(t.Context()); err == nil {
		t.Fatal("withdrew through a closed client")
	}
	select {
	case _, ok := <-events:
		t.Fatalf("an event after the client closed, or the channel closed before ctx: %v", ok)
	default:
	}
	cancel()
	for range events {
	}
}

// logged sends the message of every record it handles to a channel.
type logged chan string

func (l logged) Enabled(context.Context, slog.Level) bool { return true }
func (l logged) Handle(_ context.Context, r slog.Record) error {
	select {
	case l <- r.Message:
	default:
	}
	return nil
}
func (l logged) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l logged) WithGroup(string) slog.Handler      { return l }

// Recovery never replaces another registration of the same or a newer
// incarnation. An explicit registration may replace its own incarnation.
// Guards I01, I02.
func TestReplacedInstanceDoesNotTakeTheNameBack(t *testing.T) {
	t.Parallel()
	for _, inc := range []uint64{1, 2} {
		t.Run(proc.NodeID{Name: "b", Incarnation: inc}.String(), func(t *testing.T) {
			t.Parallel()
			testReplaced(t, inc)
		})
	}
}

func testReplaced(t *testing.T, inc uint64) {
	t.Helper()
	cli := procetcd.StartEtcd(t)
	logs := make(logged, 16)
	c := procetcd.New(cli, "/r", procetcd.WithRetry(10*time.Millisecond), procetcd.WithTTL(3*time.Second), procetcd.WithLogger(slog.New(logs)))
	old, err := c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: 1}, "b:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old(t.Context()) }()
	resp, _ := cli.Get(t.Context(), "/r/nodes/b")
	lease := clientv3.LeaseID(resp.Kvs[0].Lease)
	current, err := c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: inc}, "b:2", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = current(t.Context()) }()
	if _, err := c.Register(t.Context(), proc.NodeID{Name: "b", Incarnation: inc - 1}, "b:1", nil); !errors.Is(err, procetcd.ErrSuperseded) {
		t.Fatalf("got %v", err)
	}
	// The old instance's lease is lost, as when etcd was out of its reach.
	// It finds out at its next keepalive, and gives up on the name.
	if _, err := cli.Revoke(t.Context(), lease); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(10 * time.Second)
	for msg := ""; msg != "registration replaced, not registering again"; {
		select {
		case msg = <-logs:
		case <-deadline:
			t.Fatal("the old instance never gave up the name")
		}
	}
	if addr, err := c.Resolve(t.Context(), "b"); addr != "b:2" {
		t.Fatalf("b resolves to %q, %v", addr, err)
	}
}

// node starts a proc node over real TCP, registered in etcd after its Start
// and withdrawn after its Stop.
func node(t *testing.T, c *procetcd.Cluster, name string) *proc.Node {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	n, err := proc.NewNode(proc.Config{
		Admit:      proc.AdmitAll,
		Name:       name,
		Resolver:   c,
		Membership: c,
		DialOptions: func(string) []grpc.DialOption {
			return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	n.Register(srv)
	go func() { _ = srv.Serve(ln) }()
	withdraw := func(context.Context) error { return nil }
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = n.Stop(ctx)
		_ = withdraw(ctx)
		srv.Stop()
	})
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if withdraw, err = c.Register(t.Context(), n.ID(), ln.Addr().String(), nil); err != nil {
		t.Fatal(err)
	}
	return n
}

// Guards I10.
func TestNodesFindAndLoseEachOther(t *testing.T) {
	t.Parallel()
	cli := procetcd.StartEtcd(t)
	c := procetcd.New(cli, "/braid/test", procetcd.WithRetry(time.Hour)) // no re-registering in this test
	a, b := node(t, c, "a"), node(t, c, "b")

	// b's process is found through etcd; a monitors it.
	target, _ := b.Spawn[*wrapperspb.Int64Value](func(p *proc.Process[*wrapperspb.Int64Value]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.IsCall() {
				_ = m.Reply(wrapperspb.Int64(m.Body.GetValue()+1), nil)
			}
		}
	}, proc.WithName("echo"))
	downs := make(chan proc.Down, 1)
	ready := make(chan struct{})
	_, _ = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		p.Monitor(target)
		close(ready)
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.Down != nil {
				downs <- *m.Down
			}
		}
	})
	<-ready
	if r, err := proc.Named[*wrapperspb.Int64Value]("b", "echo").Call[*wrapperspb.Int64Value](t.Context(), a, wrapperspb.Int64(1)); err != nil || r.GetValue() != 2 {
		t.Fatalf("%v %v", r, err)
	}

	// b goes silent: its lease ends while its TCP connection stays up.
	// Only etcd can tell a, and it does.
	resp, _ := cli.Get(t.Context(), "/braid/test/nodes/b")
	if _, err := cli.Revoke(t.Context(), clientv3.LeaseID(resp.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-downs:
		if d.PID != target.PID() || d.Reason != proc.ReasonNoConnection {
			t.Fatalf("%+v", d)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a never learned that b left")
	}
}
