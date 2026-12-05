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
the older one too. Incarnations must therefore grow with each start: with
proc's default, the start time, the hosts' clocks must agree.
