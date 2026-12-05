package procetcd_test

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

func Example() {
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
