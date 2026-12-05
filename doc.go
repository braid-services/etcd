// Package procetcd keeps a braid.services/proc cluster's membership in
// etcd: a node registers under a lease it keeps alive, peers resolve its
// address from there, and when the lease ends every node that watches the
// cluster drops its links to it.
//
// The code is moving here from floatdrop/grpcproc's etcd module, and
// nothing is usable yet.
package procetcd
