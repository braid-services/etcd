# Design

Why procetcd is as it is.

## Why a lease and not just the links

proc notices a lost link by itself, as fast as gRPC keepalive allows. A
node that dies without closing its connections, behind a half-open TCP
connection or a network partition, is noticed only when keepalive gives
up, or never if keepalive is not configured. Its lease ends after the TTL
regardless: every node that watches the cluster is told it left, drops its
links to it with "left the cluster", and monitors across them fire
`Down{noconnection}`.

## Registering is the application's call

proc publishes nothing: it has no `Registrar`, and a `Member` has no
address. The application calls `Register` after the node's `Start`, with
the address its gRPC server listens on, and the withdraw `Register`
returned after `Stop`. Then, as proc's
[DESIGN.md](https://github.com/braid-services/proc/blob/main/docs/DESIGN.md)
says, unless `Stop`'s ctx cut it short, the node's processes have exited
and their `Down`s have reached its peers, which see `shutdown`, not the
`noconnection` a withdrawal first would give them.

## A restart supersedes

A node registers under its name, so a restarted node registers where its
previous incarnation is, whose lease may not have ended yet. It replaces
it: its peers see the new incarnation come up, and drop their links to the
old one. An older incarnation never replaces a newer one's record. A
compare-and-swap on the key settles it, so a registration that comes
between the read and the write is judged too: `Register` fails with
`ErrSuperseded` while a newer incarnation is registered, and an instance
that was replaced, and comes back to etcd after losing its lease, stops
registering when it finds a newer one there, rather than take the name
back. proc's peers that have seen the newer incarnation refuse links from
the older one too.

## Incarnations and the hosts' clocks

An incarnation is only as good as its order: etcd keeps the newer record,
and proc's peers the newer links. proc's default is the start time in Unix
nanoseconds, which grows within a program, and across hosts only as far
as their clocks agree. A node that restarts on a host whose clock is
behind the old one's, by more than the time between the two starts, comes
up with the smaller incarnation. While the old one's record is there,
until its withdraw or, had it died, its TTL, `Register` fails with
`ErrSuperseded`. Once it is gone, the new one registers, and peers that
met the old one refuse its links for as long as they run, as proc never
lifts that fence. Hosts whose clocks agree to within a restart, as NTP
keeps them, need nothing more; otherwise `Config.Incarnation` takes a
number the application makes grow with each start.

## What the API keeps

Each exported identifier is something an application could not write in
a few lines over proc and etcd's client, or would get wrong.

- **`Cluster` and `New`.** One value serves every node of a process: it is
  the node's `Resolver` and `Membership`, which proc calls, and registers
  the nodes for them to find.
- **`Register`** grants a lease, puts the record by a compare-and-swap
  that refuses to replace a newer incarnation, keeps the lease alive,
  registers again when it is lost unless a newer incarnation took the
  name meanwhile, and returns a withdraw that waits for all that no longer
  than its ctx. It takes what the record holds: the node's `proc.NodeID`,
  which `Node.ID` returns from `NewNode` on, the address its gRPC server
  listens on, and its metadata. Not a `proc.Member`, whose metadata is
  what a `Membership` reported and which has no address, nor the node,
  which knows neither its address nor its metadata.
- **`Resolve` and `Watch`** are proc's `Resolver` and `Membership`; proc
  calls them, the application does not.
- **`WithTTL`** is how long a node that stops answering stays registered:
  how long its peers go on trying it, against how long etcd may be out of
  a node's reach before the node registers again.
- **`WithRetry`** is the pause between attempts to register again, or to
  list again after a broken watch, which a deployment and a test set
  differently.
- **`WithLogger`**: a lease lost, a watch broken, a record skipped, a node
  superseded go where the application's logs go.
- **`ErrNotRegistered`** tells a node absent from etcd from one etcd could
  not be asked about.
- **`ErrSuperseded`** tells a node that a newer incarnation of it is
  registered: it was replaced, and should stop rather than try again.

## What went

- **`Members`**, the registered nodes read from etcd. `Node.Members` lists
  the nodes the `Cluster` reported, with their metadata, and an
  application that wants etcd's own list reads the prefix.
- **The three-quarters check.** v0.17.0 gave a lease up when none of its
  keepalives was answered within three quarters of its TTL, before etcd
  could end it: a node holding global names stopped acting as their holder
  before etcd could give them to another. Global names are not in this
  module, so nothing needs that margin, and it did harm: it gave up a
  lease etcd still kept, with the key under it, which a withdraw then did
  not revoke, and it counted from the TTL asked for, not the one etcd
  granted, so a short TTL gave up leases whose keepalives were answered.
  Now a lease is lost when etcd's client says so, closing the keepalive
  channel: etcd ended it, or answered no keepalive for the TTL it granted
  (the first keepalive, for the client's dial timeout and a second, or 5s
  without one). Until the node is registered again, `keep` holds the lease
  lost for a withdraw to revoke: the client may give up on a lease before
  etcd does. Once it is, the lease lost holds no key, and is left to end
  by itself.
