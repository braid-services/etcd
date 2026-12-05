# Invariants

What `procetcd` promises, a section each, as the code keeps it now. Each
says where the code keeps the promise and which tests fail when it does
not: every test named under **Guards** failed when the invariant was
broken on purpose (the edit is under **Broken on purpose**), and says so
in the line above its func (`// Guards I07.`). `scripts/invariants.sh`
fails CI when an invariant has no guard, or a guard names none.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-05, each edit run with `go test -race`
over the whole suite and undone. "Hung" is a test still running at the
timeout. Where nothing failed, the test named was written or changed
then, and fails with the edit.

- [I01](#i01-an-older-incarnation-never-replaces-a-newer-ones-record): An older incarnation never replaces a newer one's record
- [I02](#i02-a-replaced-instance-does-not-take-its-name-back): A replaced instance does not take its name back
- [I03](#i03-a-lost-lease-is-registered-again): A lost lease is registered again
- [I04](#i04-a-lease-whose-keepalives-go-unanswered-is-lost): A lease whose keepalives go unanswered is lost
- [I05](#i05-a-withdraw-deletes-the-key-and-waits-no-longer-than-its-ctx): A withdraw deletes the key, and waits no longer than its ctx
- [I06](#i06-watch-reports-every-node-up-then-each-change): Watch reports every node up, then each change
- [I07](#i07-a-broken-watch-lists-again-and-reports-what-changed): A broken watch lists again and reports what changed
- [I08](#i08-a-watch-ends-with-its-ctx-read-or-not): A watch ends with its ctx, read or not
- [I09](#i09-resolve-answers-the-address-a-node-registered): Resolve answers the address a node registered
- [I10](#i10-peers-drop-their-links-to-a-node-whose-lease-ends): Peers drop their links to a node whose lease ends
- [I11](#i11-etcds-errors-reach-the-caller): etcd's errors reach the caller
- [I12](#i12-a-lease-whose-keepalives-are-answered-is-kept): A lease whose keepalives are answered is kept
- [I13](#i13-a-leases-ttl-is-withttls-rounded-up-to-whole-seconds): A lease's TTL is WithTTL's, rounded up to whole seconds

## I01 An older incarnation never replaces a newer one's record

A registration puts its record only where the key holds no newer
incarnation's, and only if the key is as it read it: a registration that
came between the read and the write is judged again. A record that
cannot be read is replaced.

- **Enforced by:** `claim` (the incarnation check, and the put's compare
  on the key's `ModRevision`)
- **Guards:** TestClaimJudgesARegistrationThatCameMeanwhile,
  TestReplacedInstanceDoesNotTakeTheNameBack
- **Broken on purpose:** `claim` ignored the incarnation it read:
  TestClaimJudgesARegistrationThatCameMeanwhile,
  TestReplacedInstanceDoesNotTakeTheNameBack and 1 other. It put without
  comparing the revision: TestClaimJudgesARegistrationThatCameMeanwhile.

## I02 A replaced instance does not take its name back

`Register` fails with `ErrSuperseded` while a newer incarnation of the
node is registered. `keep`, registering again after the lease was lost,
stops when it finds one, and holds no lease: the withdraw has nothing to
revoke.

- **Enforced by:** `claim`'s `ErrSuperseded`, on which `keep` returns
  with the lease at 0
- **Guards:** TestKeepStopsWhenANewerIncarnationIsRegistered,
  TestReplacedInstanceDoesNotTakeTheNameBack
- **Broken on purpose:** `keep` went on registering after
  `ErrSuperseded`: both. TestKeepStopsWhenANewerIncarnationIsRegistered
  waited 50ms for a second registration, which under the whole suite's
  load came in some runs only, and was given 250ms.

## I03 A lost lease is registered again

When etcd lets the lease end, `keep` registers the node again under a new
lease, every retry interval, through failures, until that works, the
withdraw comes, or a newer incarnation is registered (I02).

- **Enforced by:** `keep`'s inner loop
- **Guards:** TestLostLeaseRegistersAgain,
  TestKeepRegistersAgainThroughFailures,
  TestWithRetryPausesBeforeRegisteringAgain
- **Broken on purpose:** `keep` returned once the lease was lost: both
  and 4 others; TestWithdrawDoesNotWaitOutKeepsCleanup hung. `keep`
  returned after a registration that failed:
  TestKeepRegistersAgainThroughFailures. go-mutesting found, every test
  passing: `WithRetry` set nothing, which
  TestWithRetryPausesBeforeRegisteringAgain, written then, fails;
  `keep` did not store the lease it registered again under, or went on
  registering instead of keeping it, which TestLostLeaseRegistersAgain,
  extended then to keep the new lease and withdraw it, fails; and a
  keepalive that failed was taken as the lease's end only at the
  three-quarters deadline, which TestKeepRegistersAgainThroughFailures,
  its deadline cut then from 10s to 3s, fails.

## I04 A lease whose keepalives go unanswered is lost

A lease none of whose keepalives is answered within three quarters of its
TTL is taken as lost, and the node registered again (I03).

- **Enforced by:** `alive`'s timer
- **Guards:** TestUnansweredKeepalivesRegisterAgain
- **Broken on purpose:** `alive` waited for answers without a deadline:
  TestUnansweredKeepalivesRegisterAgain, which was written then.

## I05 A withdraw deletes the key, and waits no longer than its ctx

The withdraw `Register` returns stops `keep`, waits for it until its ctx
is done, then revokes the lease `keep` holds, which deletes the key at
once. Holding none, superseded (I02) or between leases (I03), it revokes
nothing and returns nil.

- **Enforced by:** the func `Register` returns (`stop`, the wait on
  `done`, `lease`)
- **Guards:** TestRegisterResolveAndMembers,
  TestWithdrawDoesNotWaitOutKeepsCleanup, TestWithdrawWhileRegisteringAgain,
  TestKeepStopsWhenANewerIncarnationIsRegistered
- **Broken on purpose:** it revoked nothing: TestRegisterResolveAndMembers
  and 2 others. It waited for `keep` past its ctx:
  TestWithdrawDoesNotWaitOutKeepsCleanup. It revoked when it held no
  lease: TestWithdrawWhileRegisteringAgain,
  TestKeepStopsWhenANewerIncarnationIsRegistered and 1 other. It did not
  stop `keep`: TestRegisterResolveAndMembers and 9 others hung.

## I06 Watch reports every node up, then each change

`Watch` reports each registered node up, in name order, with the
incarnation and metadata it registered, then follows the prefix from the
revision it listed: a put is a member up, a delete a member down with the
incarnation and metadata of the record it deleted, or the name alone when
that record cannot be read. A record it cannot read is skipped.

- **Enforced by:** `Watch`, `follow` (`WithPrevKV`)
- **Guards:** TestWatch
- **Broken on purpose:** the nodes listed were not reported: TestWatch and
  2 others. A delete was reported without the record it deleted:
  TestWatch. A delete was not reported: TestWatch and 1 other.
  go-mutesting found, every test passing: the list stopped at the first
  record it could not read, and a response's events after one it could
  not read, or after its first, went unreported, which TestWatch,
  extended then, fails.

## I07 A broken watch lists again and reports what changed

When the watch breaks, `follow` lists the nodes again every retry
interval until a list works. It reports down each node known that is gone
or of another incarnation, then up each listed that is new or of another
incarnation, and watches from that list's revision.

- **Enforced by:** `follow`'s second loop
- **Guards:** TestWatchRecoversFromABrokenWatch,
  TestWatchListsAgainFromWhatItFollowed
- **Broken on purpose:** no node that left was reported:
  TestWatchRecoversFromABrokenWatch. A list that failed was not tried
  again: TestWatchRecoversFromABrokenWatch. go-mutesting found, every
  test passing: the watch's puts and deletes were not kept for the next
  list to be judged against, and `follow` went on listing instead of
  watching, which TestWatchListsAgainFromWhatItFollowed, written then,
  fails.

## I08 A watch ends with its ctx, read or not

Wherever `follow` waits, to send or to list again, it returns and closes
the channel once the ctx `Watch` was given is done, though nobody reads.

- **Enforced by:** `emit`'s select, and the select on the retry interval
- **Guards:** TestWatchStopsWhenNobodyReads
- **Broken on purpose:** `emit` sent without watching the ctx:
  TestWatchStopsWhenNobodyReads, which then drained the channel after the
  ctx ended, letting the send through, and passed; it now waits for
  `follow` to return without reading.

## I09 Resolve answers the address a node registered

`Resolve` answers the address in the node's record: `ErrNotRegistered`
when there is none, and an error for a record it cannot read or one
without an address.

- **Enforced by:** `Resolve`
- **Guards:** TestRegisterResolveAndMembers
- **Broken on purpose:** it answered a record without an address:
  TestRegisterResolveAndMembers. A node not registered was not
  `ErrNotRegistered`: TestRegisterResolveAndMembers. A record it could
  not read was refused as one without an address, as go-mutesting found:
  TestRegisterResolveAndMembers, which then checked the error.

## I10 Peers drop their links to a node whose lease ends

A node whose lease ends while its connections stay up is reported down to
every node that watches, which drops its links to it: monitors across
them fire `Down{noconnection}`. This is the reason for the module (see
[DESIGN.md](DESIGN.md)), and the one test that runs proc nodes over it.

- **Enforced by:** `follow`'s report of a delete, which proc's
  `Node.memberEvent` acts on
- **Guards:** TestNodesFindAndLoseEachOther
- **Broken on purpose:** a delete was not reported:
  TestNodesFindAndLoseEachOther and 1 other.

## I11 etcd's errors reach the caller

An error from etcd is returned, wrapped so that `errors.Is` finds it, by
`Resolve`, `Members`, `Watch` and `Register`. A registration that fails
after its lease was granted revokes the lease.

- **Enforced by:** each `%w`; `publish`, through `revoke`
- **Guards:** TestEtcdErrorsSurface
- **Broken on purpose:** `Resolve` wrapped etcd's error with `%v`:
  TestEtcdErrorsSurface. `publish` left a failed registration's lease to
  expire: TestEtcdErrorsSurface; TestWithdrawDoesNotWaitOutKeepsCleanup
  hung.

## I12 A lease whose keepalives are answered is kept

While etcd answers its keepalives, a node's key stays under the lease it
was registered with: `keep` gives up no lease etcd keeps (I04 gives up
only an unanswered one), so the node is not registered anew, and its
peers see no change.

- **Enforced by:** `alive`'s deadline, longer than the client's
  keepalive interval, a third of the TTL
- **Guards:** TestAnsweredKeepalivesKeepTheLease
- **Broken on purpose:** `alive`'s deadline was a twelfth of the TTL, as
  gremlins found, every test passing:
  TestAnsweredKeepalivesKeepTheLease, which was written then.

## I13 A lease's TTL is WithTTL's, rounded up to whole seconds

- **Enforced by:** `WithTTL`
- **Guards:** TestWithTTLRoundsUpToWholeSeconds
- **Broken on purpose:** `WithTTL` rounded down, and rounded a whole
  number of seconds up to the next, as gremlins found, every test
  passing: TestWithTTLRoundsUpToWholeSeconds, which was written then.

## What this map leaves open

- **The order of `Members`**, which no test can check reliably: two nodes
  come out of a map in order half the time. Phase 3's audit decides
  whether `Members` stays beside proc's `Node.Members`.
- **Log records**, which are not part of what the package promises.
