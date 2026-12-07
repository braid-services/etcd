# Invariants

What `procetcd` promises, a section each, as the code keeps it now. Each
says where the code keeps the promise and which tests fail when it does
not: every test named under **Guards** failed when the invariant was
broken on purpose (the edit is under **Broken on purpose**), and says so
in the line above its func (`// Guards I07.`). `scripts/invariants.sh`
fails CI when an invariant has no guard, or a guard names none.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-05 and 6, each edit run with `go test -race`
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
- [I13](#i13-the-options-set-what-they-say-or-keep-the-defaults): The options set what they say, or keep the defaults
- [I14](#i14-register-refuses-a-node-peers-could-not-find): Register refuses a node peers could not find
- [I15](#i15-a-closed-client-ends-the-retries): A closed client ends the retries

## I01 An older incarnation never replaces a newer one's record

A registration puts its record only where the key holds no newer
incarnation's, and only if the key is as it read it: a registration that
came between the read and the write is judged again. A record that
cannot be read, or that names another node, is replaced.

- **Enforced by:** `claim` (the incarnation check, and the put's compare
  on the key's `ModRevision`), and `decode`'s check of the name
- **Guards:** TestClaimJudgesARegistrationThatCameMeanwhile,
  TestReplacedInstanceDoesNotTakeTheNameBack
- **Broken on purpose:** `claim` ignored the incarnation it read:
  TestClaimJudgesARegistrationThatCameMeanwhile,
  TestReplacedInstanceDoesNotTakeTheNameBack and 1 other. It put without
  comparing the revision: TestClaimJudgesARegistrationThatCameMeanwhile.
  `decode` took a record naming another node as the node's:
  TestClaimJudgesARegistrationThatCameMeanwhile and 2 others.

## I02 A replaced instance does not take its name back

`Register` fails with `ErrSuperseded` while a newer incarnation of the
node is registered. `keep`, registering again after the lease was lost,
stops when it finds one, and lets its lease go, as the key is the newer
incarnation's: the withdraw has nothing to revoke.

- **Enforced by:** `claim`'s `ErrSuperseded`, on which `keep` returns
  with the lease at 0
- **Guards:** TestKeepStopsWhenANewerIncarnationIsRegistered,
  TestReplacedInstanceDoesNotTakeTheNameBack
- **Broken on purpose:** `keep` went on registering after
  `ErrSuperseded`: both. It held its lease then, which the withdraw
  revoked: TestKeepStopsWhenANewerIncarnationIsRegistered. That test
  waited 50ms for a second registration, which under the whole suite's
  load came in some runs only, and was given 250ms.

## I03 A lost lease is registered again

When the lease is lost (I04), `keep` registers the node again under a new
lease after the retry interval, and again after each try that fails, until
one works, the withdraw comes, a newer incarnation is registered (I02), or
the client is closed (I15), and keeps the new lease, which the withdraw
then revokes.

- **Enforced by:** `keep`'s inner loop
- **Guards:** TestLostLeaseRegistersAgain,
  TestKeepRegistersAgainThroughFailures,
  TestWithRetryPausesBeforeRegisteringAgain
- **Broken on purpose:** `keep` returned once the lease was lost:
  TestLostLeaseRegistersAgain, TestKeepRegistersAgainThroughFailures,
  TestWithRetryPausesBeforeRegisteringAgain and 5 others;
  TestWithdrawDoesNotWaitOutKeepsCleanup hung. It returned after a
  registration that failed: TestKeepRegistersAgainThroughFailures and 1
  other. `WithRetry` set nothing: TestWithRetryPausesBeforeRegisteringAgain.
  It did not store the lease it registered again under:
  TestLostLeaseRegistersAgain. go-mutesting found the last two with every
  test passing; the tests that fail were written or changed then.

## I04 A lease whose keepalives go unanswered is lost

A lease that etcd ends, or none of whose keepalives etcd answers in time,
as when etcd is out of the node's reach, is lost, and the node registers
again (I03) once etcd answers. In time is the TTL etcd granted after the
last answer, and for a lease's first keepalive, the client's dial timeout
and a second, or 5s without one. A `KeepAlive` the client refuses, closed,
is a lost lease at once.

- **Enforced by:** `alive`, which returns when clientv3 closes the
  keepalive channel, at etcd's answer that the lease is gone or at its
  deadline, or refuses `KeepAlive`
- **Guards:** TestUnansweredKeepalivesRegisterAgain,
  TestKeepRegistersAgainThroughFailures
- **Broken on purpose:** `alive` kept the lease alive by hand, every third
  of the TTL, and took only etcd's answer that the lease was gone as its
  end: TestUnansweredKeepalivesRegisterAgain,
  TestKeepRegistersAgainThroughFailures and 2 others;
  TestWithdrawDoesNotWaitOutKeepsCleanup hung.

## I05 A withdraw deletes the key, and waits no longer than its ctx

The withdraw `Register` returns stops `keep`, waits for it until its ctx
is done, then revokes the lease `keep` holds, which deletes the key at
once; a lease etcd ended already, which took the key with it, counts as
revoked. Between leases (I03) it revokes the one lost, which etcd may hold
yet with the key, when the client gave up on it first. Superseded (I02)
or withdrawn already, it holds none, revokes nothing and returns nil. A
withdraw whose revoke failed still holds the lease, and may be called
again.

- **Enforced by:** the func `Register` returns (`stop`, the wait on
  `done`, `lease`, stored as 0 only once revoked)
- **Guards:** TestRegisterAndResolve,
  TestWithdrawDoesNotWaitOutKeepsCleanup, TestWithdrawWhileRegisteringAgain,
  TestKeepStopsWhenANewerIncarnationIsRegistered, TestWithdrawRevokesOnce
- **Broken on purpose:** it revoked nothing: TestRegisterAndResolve,
  TestWithdrawRevokesOnce, TestWithdrawWhileRegisteringAgain and 6 others.
  It waited for `keep` past its ctx: TestWithdrawDoesNotWaitOutKeepsCleanup.
  It revoked when it held no lease:
  TestKeepStopsWhenANewerIncarnationIsRegistered, TestWithdrawRevokesOnce.
  It kept the lease it revoked, revoking it again at the next withdraw;
  it let the lease go before revoking it, so that one which failed could
  not be tried again; and it took a lease etcd had ended as a failure:
  TestWithdrawRevokesOnce, each. `keep` let the lost lease go before
  registering again: TestWithdrawWhileRegisteringAgain. It
  did not stop `keep`: TestRegisterAndResolve,
  TestWithdrawWhileRegisteringAgain, TestWithdrawRevokesOnce and 11 others
  hung.

## I06 Watch reports every node up, then each change

`Watch` reports each registered node up, in name order, with the
incarnation and metadata it registered, then follows the prefix from the
revision it listed: a put is a member up, a node registered again as it
was included, which tells proc to dial it at once, and a delete a member
down as it was reported up. A record it cannot read, or that names another
node than its key, is skipped, and the events after it in the same
response are reported; a node whose record becomes one is reported down,
as a list would find it gone, and the delete of a key of no node reported
up reports nothing.

- **Enforced by:** `Watch`, `list`, `follow` (`known`), `decode`
- **Guards:** TestWatch
- **Broken on purpose:** the nodes listed were not reported: TestWatch and
  3 others. A put of the registration a node was reported up with was
  skipped: TestWatch. A delete reported a node never reported up:
  TestWatch. A
  delete was not reported: TestWatch and 2 others. A node whose record no
  longer reads stayed up: TestWatch and 1 other. `decode` took a record
  naming another node as the node's: TestWatch and 2 others. go-mutesting
  found, every test passing, the list stopping at the first record it
  could not read, and a response's events after one it could not read, or
  after its first, unreported; TestWatch, extended then, fails.

## I07 A broken watch lists again and reports what changed

When the watch breaks, `follow` lists the nodes again after the retry
interval, and again after each list that fails. It judges the list against
what it reported so far, the watch's puts and deletes included: it reports
down each node known that is gone or of another incarnation, then up each
listed whose record was put since, as the watch would have, and watches
from that list's revision.

- **Enforced by:** `follow`'s second loop, and `known`, which the watch's
  events keep, with each record's revision (`listed`)
- **Guards:** TestWatchRecoversFromABrokenWatch,
  TestWatchListsAgainFromWhatItFollowed
- **Broken on purpose:** no node that left was reported:
  TestWatchListsAgainFromWhatItFollowed, TestWatchRecoversFromABrokenWatch.
  A list that failed was not tried again: TestWatchRecoversFromABrokenWatch.
  Only a node new or of another incarnation was reported up, and, with
  metadata compared too, a node registered again as it was not:
  TestWatchRecoversFromABrokenWatch, each. The watch kept no revision of
  a put, so a node unchanged was reported up again:
  TestWatchListsAgainFromWhatItFollowed; a list kept none:
  TestWatchListsAgainFromWhatItFollowed and 1 other. A node
  whose record no longer reads stayed known to the next list, which
  reported it down again: TestWatchListsAgainFromWhatItFollowed and 1
  other. The watch's puts were not kept for the next list:
  TestWatchListsAgainFromWhatItFollowed and 2 others. go-mutesting found
  that, and `follow` listing again instead of watching, with every test
  passing; TestWatchListsAgainFromWhatItFollowed was written then.

## I08 A watch ends with its ctx, read or not

Wherever `follow` waits, to send or to list again, it returns and closes
the channel once the ctx `Watch` was given is done, though nobody reads.

- **Enforced by:** `emit`'s select, and the select on the retry interval
- **Guards:** TestWatchStopsWhenNobodyReads
- **Broken on purpose:** `emit` sent without watching the ctx:
  TestWatchStopsWhenNobodyReads, which once drained the channel after the
  ctx ended, letting the send through, and passed; it waits for `follow`
  to return without reading.

## I09 Resolve answers the address a node registered

`Resolve` answers the address in the node's record: `ErrNotRegistered`
when there is none, and an error for a record it cannot read, one that
names another node, or one without an address.

- **Enforced by:** `Resolve`, `decode`
- **Guards:** TestRegisterAndResolve
- **Broken on purpose:** it answered a record without an address:
  TestRegisterAndResolve. A node not registered was not
  `ErrNotRegistered`: TestRegisterAndResolve. `decode` took a record
  naming another node as the node's: TestRegisterAndResolve and 2 others.
  `decode` went on past a field it could not read, as go-mutesting found
  with every test passing: TestRegisterAndResolve, given then a record
  whose name is its key's and whose incarnation is not a number.

## I10 Peers drop their links to a node whose lease ends

A node whose lease ends while its connections stay up is reported down to
every node that watches, which drops its links to it: monitors across
them fire `Down{noconnection}`. This is the reason for the module (see
[DESIGN.md](DESIGN.md)), and the one test that runs proc nodes over it.

- **Enforced by:** `follow`'s report of a delete, which proc's
  `Node.memberEvent` acts on
- **Guards:** TestNodesFindAndLoseEachOther
- **Broken on purpose:** a delete was not reported:
  TestNodesFindAndLoseEachOther and 2 others.

## I11 etcd's errors reach the caller

An error from etcd is returned, wrapped so that `errors.Is` finds it, by
`Resolve`, `Watch`, `Register` and the withdraw. A registration that fails
after its lease was granted revokes the lease.

- **Enforced by:** each `%w`; `publish`, through `revoke`
- **Guards:** TestEtcdErrorsSurface
- **Broken on purpose:** `Resolve` wrapped etcd's error with `%v`:
  TestEtcdErrorsSurface. `publish` left a failed registration's lease to
  expire: TestEtcdErrorsSurface and 1 other;
  TestWithdrawDoesNotWaitOutKeepsCleanup hung. The withdraw dropped
  `Revoke`'s error, as go-mutesting found with every test passing:
  TestEtcdErrorsSurface, which then failed a revoke.

## I12 A lease whose keepalives are answered is kept

While etcd answers its keepalives, a node's key stays under the lease it
was registered with: `keep` gives up no lease etcd keeps, so the node is
not registered anew, and its peers see no change.

- **Enforced by:** `alive`, which gives the lease up only when clientv3
  closes the keepalive channel
- **Guards:** TestAnsweredKeepalivesKeepTheLease
- **Broken on purpose:** `alive` gave the lease up at its first answer:
  TestAnsweredKeepalivesKeepTheLease and 2 others. Written when gremlins
  found `alive`'s former deadline, three quarters of the TTL, cut to a
  twelfth with every test passing.

## I13 The options set what they say, or keep the defaults

A lease's TTL is `WithTTL`'s, rounded up to whole seconds. `WithTTL` and
`WithRetry` of zero or less keep the defaults, 10s and 1s.

- **Enforced by:** `WithTTL`, `WithRetry`
- **Guards:** TestWithTTLRoundsUpToWholeSeconds,
  TestOptionsBelowOneKeepTheDefaults
- **Broken on purpose:** `WithTTL` rounded down, and rounded a whole
  number of seconds up to the next, as gremlins found with every test
  passing: TestWithTTLRoundsUpToWholeSeconds, written then. `WithTTL` of
  zero or less set the TTL, and `WithRetry` the interval:
  TestOptionsBelowOneKeepTheDefaults.

## I14 Register refuses a node peers could not find

`Register` refuses a node without a name or an address, and a name,
address or metadata that is not valid UTF-8, which its JSON record cannot
carry. It publishes nothing for it.

- **Enforced by:** `Register`'s checks, and its return of
  `json.Marshal`'s error
- **Guards:** TestRegisterRefusesWhatPeersCouldNotFind
- **Broken on purpose:** it took a node without a name, one without an
  address, and published a record it could not encode, discarding the
  error: TestRegisterRefusesWhatPeersCouldNotFind, each.

## I15 A closed client ends the retries

Once the client `New` was given is closed, `keep` registers nothing again
and returns, leaving its lease to the withdraw, which then fails; and the
watch lists nothing again, and closes its channel when its ctx is done,
as proc's `Membership` asks.

- **Enforced by:** `closed`, the client's `Ctx().Done()`, in the selects
  of `keep` and `follow` on the retry interval
- **Guards:** TestClosedClientStopsTheRetries
- **Broken on purpose:** `keep` went on registering after the client was
  closed; the watch went on listing; and it closed its channel before its
  ctx was done: TestClosedClientStopsTheRetries, each.

## What this map leaves open

- **Log records**, which are not part of what the package promises, though
  tests check that withdrawing a kept lease logs nothing, and that a
  closed client is not logged as a lease lost.
