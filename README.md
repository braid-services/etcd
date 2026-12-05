# etcd

Cluster membership for [braid.services/proc](https://github.com/braid-services/proc)
on etcd, package `procetcd`: a node registers under a lease it keeps
alive, peers resolve its address from there, and when the lease ends
every node that watches the cluster drops its links to it.

It is moving here from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s etcd module,
onto proc's API. Nothing here is usable yet; [PLAN.md](PLAN.md) says what
comes and in what order.
