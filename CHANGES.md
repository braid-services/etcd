# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the records under `<prefix>/nodes/` says whether nodes
of the last release and the new one can share a prefix.

## v0.7.0 (2026-12-21)

The API and the records under `<prefix>/nodes/` are unchanged. Nodes on
v0.6.0 and v0.7.0 can share an etcd prefix.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/etcd@v0.7.0
```

## v0.6.0 (2026-12-16)

The records under `<prefix>/nodes/` are unchanged. Nodes on v0.5.0 and
v0.6.0 can share a prefix.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/etcd@v0.6.0
```

### Fixed

- A lost registration reply no longer leaves a lease behind on withdrawal.
  Recovery does not take a name back from a replacement with the same
  incarnation.
- Watches require an etcd leader. After a gap, a key deleted and created
  again is recognized as a replacement even if its value is unchanged.
- Registration respects cancellation. A successful withdrawal is final,
  and closing the client stops retries even if the keepalive channel stays
  open.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. The API and the records under `<prefix>/nodes/` are v0.4.0's, yet
nodes of v0.4.0 and v0.5.0 share no prefix: they find each other there, and
their links are refused. A v0.5 cluster of its own registers under a prefix
of its own.

```sh
go get braid.services/etcd@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. The API and the records under `<prefix>/nodes/` are
v0.2.0's, yet nodes of v0.2.0 and v0.4.0 share no prefix: they find each
other there, and their links are refused. A v0.4 cluster of its own
registers under a prefix of its own. From this release, etcd's minor
version is proc's, and there is no v0.3.

```sh
go get braid.services/etcd@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.2.0 (2026-12-08)

For braid.services/proc v0.2.0, whose `Hooks` is a struct of funcs. The
API and the records under `<prefix>/nodes/` are v0.1.0's: nodes of v0.1.0
and v0.2.0 share a prefix.

```sh
go get braid.services/etcd@v0.2.0
```

### Breaking

- Requires braid.services/proc v0.2.1. proc v0.2.0 made `Hooks` a struct of funcs
  and removed `NopHooks` and `JoinHooks`: code that implements proc's
  `Hooks`, or uses either, moves as
  [proc's notes](https://github.com/braid-services/proc/blob/v0.2.0/CHANGES.md#v020-2026-12-08)
  say.

### Fixed

- `Register`'s and `Watch`'s docs said a lost lease is registered again,
  and a broken watch listed again, every retry interval until that works.
  They try again after the retry interval, and after each try that
  fails; a try waits as long as etcd's client does, which is until etcd
  answers.

## v0.1.0 (2026-12-06)

The first release of `braid.services/etcd`: a braid.services/proc
cluster's membership in etcd. A node registers under a lease it keeps
alive, peers resolve its address from there, and when the lease ends
every node that watches the cluster drops its links to it.

It is pre-1.0: a minor release may break the API or the records, and its
notes say how to move. It requires proc v0.1.0.

```sh
go get braid.services/etcd@v0.1.0
```

[pkg.go.dev/braid.services/etcd](https://pkg.go.dev/braid.services/etcd)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Moving from floatdrop/grpcproc/etcd v0.17.0

The package is `github.com/floatdrop/grpcproc/etcd` at v0.17.0, the
release that goes with grpcproc v0.17.0, moved onto proc. To move:

- **Imports.** Import `braid.services/etcd` where you imported
  `github.com/floatdrop/grpcproc/etcd`; its package is `procetcd`, where
  it was `grpcprocetcd`, and its errors say `procetcd: `.
  braid.services/proc replaces grpcproc, whose own moves
  [its notes](https://github.com/braid-services/proc/blob/v0.1.0/CHANGES.md)
  list.
- **The application registers its node.** proc has no `Registrar`,
  `Config.Advertise` or `Config.Metadata`, so `Start` registers nothing
  and `Stop` withdraws nothing. After `Start`, call
  `cluster.Register(ctx, node.ID(), addr, metadata)` with what was
  `Advertise` and `Metadata`, and after `Stop` the withdraw it returned.
  `Resolver` and `Membership` are the `Cluster`, as before.
- **Global names are gone**, with `Cluster.Names`: proc's `Names` looks a
  name up and no more, so `Config.Names` stays unset for an etcd cluster.
- **`Members` is gone.** `Node.Members` lists the nodes the `Cluster`
  reported, with their metadata, and `Cluster.Resolve(ctx, name)` gives
  a node's address, which proc's `Member` does not hold.
- **The records are v0.17.0's**, `<prefix>/nodes/<name>` holding
  `{"name","incarnation","addr","metadata"}`, but proc's nodes and
  grpcproc's do not share a cluster, as proc's notes say: give the braid
  nodes a prefix of their own.
- **`WithTTL` and `WithRetry` of zero or less keep the default**, where
  v0.17.0 took them.

### Fixed

- The list after a broken watch compared incarnations only: a node that
  registered again meanwhile, the same incarnation with other metadata,
  went unreported, and `Node.Members` kept its old metadata; so did one
  registered again as it was, whose peers then did not dial it at once,
  as an up tells proc to. Each node whose record was put since is
  reported up, as the watch would have.
- A record that names another node than its key's was listed under its
  name and followed under its key, so each list after a broken watch
  reported it down and up. `Watch` skips it, `Resolve` refuses it, and a
  registration replaces it. A node whose record was overwritten with one
  that cannot be read stayed up until the next list after a broken watch
  reported it down; the watch reports it down at once.
- The delete of a key whose record could not be read was reported as a
  node down, of incarnation 0, and so was the delete of the key of a node
  reported down already. A delete reports only a node reported up, as it
  was reported.
- `Register` discarded the error encoding its record, for a name,
  address or metadata that is not valid UTF-8, and published what was
  left. It returns the error, and publishes nothing.
- `Register` took a node without a name or an address, which `Resolve`
  then refused. It refuses them.
- A lease none of whose keepalives was answered within three quarters of
  its TTL was given up, though etcd still kept it and the key under it: a
  withdraw then revoked nothing, and the key stayed until the TTL. With a
  TTL of zero or less, or under etcd's minimum, which etcd raises, the
  check fired between keepalives that were answered, and the node
  registered again every retry interval. A lease is now given up when
  etcd's client gives it up: etcd ended it, or answered no keepalive for
  the TTL it granted (the first keepalive, for the client's dial timeout
  and a second, or 5s without one).
- A withdraw while the node registered again, its lease lost, revoked
  nothing, though etcd might hold the lease yet, and the key under it. It
  revokes the lease lost.
- A withdraw failed for a lease etcd had ended, which took the key with
  it, and so did a second withdraw. Both return nil. A withdraw that
  failed otherwise may be called again, and revokes the lease.
- Once the etcd client was closed, a registration tried again every
  retry interval, and a watch listed again, each logging every try, for
  as long as the process ran. Both stop; a watch then lists nothing
  again, and closes its channel when its ctx is done.
