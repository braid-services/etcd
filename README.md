<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# etcd

[![CI](https://github.com/braid-services/etcd/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/etcd/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/etcd/actions/workflows/ci.yml)

Cluster membership for [braid.services/proc](https://github.com/braid-services/proc)
on etcd, package `procetcd`: a node registers under a lease it keeps
alive, its peers resolve its address from there, and when the lease ends,
revoked by the node's withdraw or run out as etcd stopped hearing from it,
every node that watches the cluster drops its links to it.

```sh
go get braid.services/etcd
```

Go 1.27.1 or later, as for proc, and etcd v3.

**Pre-1.0.** Until 1.0 a minor release may change the API and the
records; [CHANGES.md](CHANGES.md) says what changed and how to move, from
floatdrop/grpcproc v0.17.0's `etcd` module included.

## Example

Two nodes of one cluster, in one program for the example: each serves
gRPC on a port of its own and registers in etcd after `Start`, where the
other finds it. It needs an etcd at localhost:2379.

```go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"time"

	procetcd "braid.services/etcd"
	"braid.services/proc"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func main() {
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"localhost:2379"}, DialTimeout: 5 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	// The client waits for an etcd that does not answer: give up after 10s.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = run(ctx, cli, os.Stdout)
	cancel()
	_ = cli.Close()
	if err != nil {
		log.Fatal(err)
	}
	// It prints:
	// b's echo answered hello
}

// run starts two nodes of one cluster, a and b, in one program for the
// example, and calls b's process from a: a finds b's address in etcd.
func run(ctx context.Context, cli *clientv3.Client, out io.Writer) error {
	cluster := procetcd.New(cli, "/braid/example")
	a, stopA, err := start(ctx, cluster, "a")
	if err != nil {
		return err
	}
	defer stopA()
	b, stopB, err := start(ctx, cluster, "b")
	if err != nil {
		return err
	}
	defer stopB()

	if _, err := b.Spawn[*wrapperspb.StringValue](echo, proc.WithName("echo")); err != nil {
		return err
	}
	reply, err := proc.Named[*wrapperspb.StringValue]("b", "echo").Call[*wrapperspb.StringValue](ctx, a, wrapperspb.String("hello"))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, "b's echo answered", reply.GetValue())
	return err
}

// start starts a node that serves gRPC on a port of its own, registered in
// etcd after Start, and returns what stops it, withdrawing it after Stop.
func start(ctx context.Context, cluster *procetcd.Cluster, name string) (*proc.Node, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	node, err := proc.NewNode(proc.Config{
		Name:       name,
		Resolver:   cluster,
		Membership: cluster,
		Admit:      proc.AdmitAll, // any peer: no credentials in this example
		DialOptions: func(string) []grpc.DialOption {
			return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		},
	})
	if err != nil {
		_ = ln.Close()
		return nil, nil, err
	}
	srv := grpc.NewServer()
	node.Register(srv)
	go func() { _ = srv.Serve(ln) }()
	withdraw := func(context.Context) error { return nil } // until registered
	stop := func() {
		// A ctx of its own: ctx may have run out, and a stop cut short
		// would leave the node registered until its TTL.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = node.Stop(ctx)
		_ = withdraw(ctx)
		srv.Stop()
	}
	if err := node.Start(ctx); err != nil {
		stop()
		return nil, nil, err
	}
	w, err := cluster.Register(ctx, node.ID(), ln.Addr().String(), map[string]string{"version": "1.0"})
	if err != nil {
		stop()
		return nil, nil, err
	}
	withdraw = w
	return node, stop, nil
}

// echo answers each call with what it was sent.
func echo(p *proc.Process[*wrapperspb.StringValue]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		_ = m.Reply(m.Body, nil)
	}
}
```

`Register` keeps a node's lease alive whether the node runs or not, until
its withdraw or the etcd client is closed. After losing a lease, it stops
retrying if it finds another registration of the same or a newer
incarnation. Withdraw a stopped node after its `Stop`, which has closed
its links and sent its processes' Downs. A node withdrawn first is
reported down while it runs, and its peers' monitors across their links
to it fire `Down{noconnection}`. A node whose process dies loses its
links as its connections close, and
monitors across them fire `Down{noconnection}`; it stays registered until
its lease's TTL runs out (`WithTTL`, 10s by default). So does one whose
connections stay up or half-open, behind a partition or on a hung host,
whose peers then drop their links to it, monitors across them firing
`Down{noconnection}`. A node that restarts registers its new incarnation
over the old one's record, and an older incarnation never replaces a
newer one's.

## Documentation

- The guide on braid.services:
  [membership in etcd](https://braid.services/docs/membership).
- [pkg.go.dev/braid.services/etcd](https://pkg.go.dev/braid.services/etcd):
  the API, each identifier with its contract.
- [docs/DESIGN.md](docs/DESIGN.md): why each part is as it is, and what was
  left out.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [CHANGES.md](CHANGES.md): what changed, release by release.

## License

MIT: see [LICENSE](LICENSE).
