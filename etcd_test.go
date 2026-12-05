package procetcd_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/url"
	"reflect"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	procetcd "braid.services/etcd"
	"braid.services/proc"
)

func freeURL(t *testing.T) url.URL {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return url.URL{Scheme: "http", Host: ln.Addr().String()}
}

// startEtcd runs a single-member etcd in the test process.
func startEtcd(t *testing.T) *clientv3.Client {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	client, peer := freeURL(t), freeURL(t)
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{client}, []url.URL{client}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{peer}, []url.URL{peer}
	cfg.InitialCluster = cfg.Name + "=" + peer.String()
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(20 * time.Second):
		t.Fatal("etcd did not start")
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{client.String()}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func next(t *testing.T, ch <-chan proc.MemberEvent) proc.MemberEvent {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(10 * time.Second):
		t.Fatal("no member event")
		return proc.MemberEvent{}
	}
}

func TestRegisterResolveAndMembers(t *testing.T) {
	cli := startEtcd(t)
	c := procetcd.New(cli, "/test/", procetcd.WithTTL(5*time.Second))
	withdraw, err := c.Register(t.Context(), proc.Member{Name: "a", Incarnation: 7}, "10.0.0.1:9000")
	if err != nil {
		t.Fatal(err)
	}
	if addr, err := c.Resolve(t.Context(), "a"); err != nil || addr != "10.0.0.1:9000" {
		t.Fatalf("%q %v", addr, err)
	}
	if _, err := c.Resolve(t.Context(), "nobody"); !errors.Is(err, procetcd.ErrNotRegistered) {
		t.Fatalf("got %v", err)
	}
	// A record that is not JSON, and one without an address.
	_, _ = cli.Put(t.Context(), "/test/nodes/garbage", "{not json")
	if _, err := c.Resolve(t.Context(), "garbage"); err == nil {
		t.Fatal("garbage resolved")
	}
	noAddr, err := c.Register(t.Context(), proc.Member{Name: "b", Incarnation: 1}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Resolve(t.Context(), "b"); err == nil {
		t.Fatal("resolved a node without an address")
	}
	members, err := c.Members(t.Context())
	if err != nil || len(members) != 2 || members[0].Name != "a" || members[0].Incarnation != 7 || members[1].Name != "b" {
		t.Fatalf("%+v %v", members, err) // garbage is skipped
	}
	// Withdrawing removes the key at once.
	if err := withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = noAddr(t.Context())
	if _, err := c.Resolve(t.Context(), "a"); !errors.Is(err, procetcd.ErrNotRegistered) {
		t.Fatalf("still registered: %v", err)
	}
	// Withdrawing twice revokes a lease that is gone.
	if err := withdraw(t.Context()); err == nil {
		t.Fatal("second withdraw succeeded")
	}
}

func TestWatch(t *testing.T) {
	cli := startEtcd(t)
	c := procetcd.New(cli, "/w")
	_, _ = c.Register(t.Context(), proc.Member{Name: "a", Incarnation: 1, Metadata: map[string]string{"version": "1.2"}}, "a:1")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events, err := c.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The snapshot first.
	// The snapshot carries the metadata a node registered with.
	if ev := next(t, events); !ev.Up || !reflect.DeepEqual(ev.Member, proc.Member{Name: "a", Incarnation: 1, Metadata: map[string]string{"version": "1.2"}}) {
		t.Fatalf("%+v", ev)
	}
	wb, _ := c.Register(t.Context(), proc.Member{Name: "b", Incarnation: 1}, "b:1")
	if ev := next(t, events); !ev.Up || ev.Member.Name != "b" {
		t.Fatalf("%+v", ev)
	}
	// b stops: a down with its incarnation.
	_ = wb(t.Context())
	if ev := next(t, events); ev.Up || !reflect.DeepEqual(ev.Member, proc.Member{Name: "b", Incarnation: 1}) {
		t.Fatalf("%+v", ev)
	}
	// a restarts before its old lease expired: the new incarnation replaces it.
	wa2, _ := c.Register(t.Context(), proc.Member{Name: "a", Incarnation: 2}, "a:2")
	if ev := next(t, events); !ev.Up || ev.Member.Incarnation != 2 {
		t.Fatalf("%+v", ev)
	}
	// Garbage is skipped; deleting it is a down for whichever incarnation.
	_, _ = cli.Put(t.Context(), "/w/nodes/junk", "{")
	_, _ = cli.Delete(t.Context(), "/w/nodes/junk")
	if ev := next(t, events); ev.Up || !reflect.DeepEqual(ev.Member, proc.Member{Name: "junk"}) {
		t.Fatalf("%+v", ev)
	}
	_ = wa2(t.Context())
	next(t, events)
	cancel()
	for range events {
	}
}

func TestLostLeaseRegistersAgain(t *testing.T) {
	cli := startEtcd(t)
	c := procetcd.New(cli, "/l", procetcd.WithRetry(10*time.Millisecond))
	withdraw, err := c.Register(t.Context(), proc.Member{Name: "a", Incarnation: 1}, "a:1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = withdraw(t.Context()) }()
	resp, _ := cli.Get(t.Context(), "/l/nodes/a")
	first := clientv3.LeaseID(resp.Kvs[0].Lease)
	// As if etcd had lost the lease: the key goes, then comes back.
	if _, err := cli.Revoke(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, _ := cli.Get(t.Context(), "/l/nodes/a")
		if len(resp.Kvs) == 1 && clientv3.LeaseID(resp.Kvs[0].Lease) != first {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not registered again")
		}
		time.Sleep(10 * time.Millisecond)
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

// An instance that was replaced cannot register its name again, neither
// anew nor when it comes back to etcd after losing its lease: peers go on
// resolving the name to the instance that replaced it.
func TestReplacedInstanceDoesNotTakeTheNameBack(t *testing.T) {
	cli := startEtcd(t)
	logs := make(logged, 16)
	c := procetcd.New(cli, "/r", procetcd.WithRetry(10*time.Millisecond), procetcd.WithLogger(slog.New(logs)))
	old, err := c.Register(t.Context(), proc.Member{Name: "b", Incarnation: 1}, "b:1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old(t.Context()) }()
	resp, _ := cli.Get(t.Context(), "/r/nodes/b")
	lease := clientv3.LeaseID(resp.Kvs[0].Lease)
	current, err := c.Register(t.Context(), proc.Member{Name: "b", Incarnation: 2}, "b:2")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = current(t.Context()) }()
	if _, err := c.Register(t.Context(), proc.Member{Name: "b", Incarnation: 1}, "b:1"); !errors.Is(err, procetcd.ErrSuperseded) {
		t.Fatalf("got %v", err)
	}
	// The old instance's lease is lost, as when etcd was out of its reach.
	// It finds out at its next keepalive, and gives up on the name.
	if _, err := cli.Revoke(t.Context(), lease); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(10 * time.Second)
	for msg := ""; msg != "replaced by a newer incarnation, not registering again"; {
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
	if withdraw, err = c.Register(t.Context(), proc.Member{Name: name, Incarnation: n.ID().Incarnation}, ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNodesFindAndLoseEachOther(t *testing.T) {
	cli := startEtcd(t)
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
