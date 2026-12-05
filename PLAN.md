# Plan: braid.services/etcd

The etcd module of floatdrop/grpcproc, `github.com/floatdrop/grpcproc/etcd`,
moved to its own repository and onto braid.services/proc: cluster
membership on etcd. A node registers under a lease it keeps alive, peers
resolve its address from there, and when the lease ends every node that
watches the cluster drops its links to it. Minimal, documented, and
checked against a written list of what it promises, as proc, actor and
protoc-gen-braid are. The source is v0.17.0's `etcd/` (de3fcf2), whose
code is the module's last tag, etcd/v0.17.0, which differs only in
pinning grpcproc v0.17.0 rather than v0.16.0. It is frozen: no fixes land
there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Phases 0 to 4 are done (2026-12-06). The repository is on GitHub, and
braid.services serves its path. The import brought v0.17.0's thirteen
tests of `etcd.go`, which pass against proc v0.1.0 and etcd v3.7.4. The
safety net: `docs/INVARIANTS.md` maps the package's promises to their
guards, each broken on purpose; coverage is 100% and CI holds it there;
both mutation passes leave no survivor but the equivalents, listed with
their reasons; and the tests run in parallel, each with its etcd, in
about 10s, and pass the nightly's stress, 25 runs on each of 1, 2, 4 and
8 CPUs.
The audit: `Register` takes the node's ID, address and metadata (D9);
`Members` and `alive`'s three-quarters check are gone, and
`docs/DESIGN.md` says why, and why each identifier left stays; the bugs
v0.17.0 let through are fixed, each with a test and a section of the
map; and `CHANGES.md` says how to move from v0.17.0. The documentation:
the README's program is one `TestReadme` runs against an etcd of its own,
the package's doc and `docs/DESIGN.md` say what the code does, and the
site's Cluster page links the module. Phase 5, the release, is next.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/etcd`, package `procetcd` at its root. The repository is github.com/braid-services/etcd, and braid.services serves the import path | An application imports it beside etcd's client, `go.etcd.io/etcd/client/v3`, and the two names do not mix. The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | Membership only: proc's `Resolver` and `Membership`, and the registration of a node. Global names, `Cluster.Names` over `<prefix>/names/`, are not imported | proc's `Names` is `Lookup` alone since v0.1.0: claiming, waiting for, releasing and fencing a name, most of v0.17.0's `names.go`, is no longer proc's to call. `Config.Names` stays unset for an etcd cluster until a later step designs claims (After: global names). What served names alone goes with them: `keep`'s calls to the store, and `leases` and `leaseOf`, by which a claim found its node's lease |
| D3 | Fresh history: one import commit naming floatdrop/grpcproc@v0.17.0 | The rationale in v0.17.0's `etcd/README.md`, why a lease and not just the links, and how incarnations settle a restart, moves into this repository's `docs/DESIGN.md` as it is needed |
| D4 | Dependencies: the standard library, braid.services/proc and etcd's client, `go.etcd.io/etcd/client/v3`, with the API module it requires, `go.etcd.io/etcd/api/v3`, for the errors etcd answers; for the tests, etcd's server, `go.etcd.io/etcd/server/v3`, and the gRPC and protobuf that proc's API takes | The tests run a real etcd in the test process (`embed`), and fakes of the client's `KV`, `Lease` and `Watcher` reach the errors a real one rarely gives; their nodes listen on a `grpc.Server` and send a `proto.Message`. An application's build compiles the client, not the server. What procetcd needs of proc is changed in proc, not worked around here |
| D5 | Registration is the application's call, as proc's v0.1.0 notes say: proc has no `Registrar`, `Config.Advertise`, `Config.Metadata` or `Member.Addr`. `Cluster.Register` stays, with v0.17.0's logic, called after `Start`, and its withdraw after `Stop` | Phase 1 gives `Register` the smallest change that compiles, the address beside the member: `Register(ctx, self proc.Member, addr string)`. Its shape is D9 |
| D6 | The keys stay v0.17.0's: a node is `<prefix>/nodes/<name>`, holding `{"name","incarnation","addr","metadata"}` as JSON, under its lease | `etcdctl get --prefix` reads them, and the prefix's other keys are left to later modules. proc's nodes and grpcproc's do not share a cluster (proc's v0.1.0 notes), so an installation that moves gives its braid nodes a prefix of their own |
| D7 | Verification as in proc and actor: coverage at 100%, mutation testing in their two passes, an invariant map of what the package promises, and a test of proc nodes that find each other through etcd and drop their links when a lease ends | No formal model, and no `testing/synctest`: etcd keeps leases on its own clock, over real sockets, which a bubble's time does not reach. The tests wait for events with deadlines, so a nightly stress run, as actor's, measures their flakes |
| D8 | The first tag is v0.1.0, and requires proc v0.1.0 or later | Never tag a version not meant to exist, as the proxy keeps it |
| D9 | `Register(ctx, id proc.NodeID, addr string, metadata map[string]string)`, settled in Phase 3 (was Q1) | It takes what the record holds: `node.ID()`, the address the node's server listens on, and its metadata. Not a `proc.Member`, whose metadata is what a `Membership` reported and which has no address, nor the node, which knows neither |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open: Q1, what `Register` takes, is D9.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository `braid-services/etcd`.
2. `go.mod`: `module braid.services/etcd`, `go 1.27.1`, no requirements
   until Phase 1 brings code that has them; `doc.go`, the package clause
   and its doc.
3. `LICENSE` (MIT), actor's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: actor's working rules, and D4's.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/etcd` (D1).

Done when: CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/etcd@main` resolves from a
module outside the repository.

## Phase 1: import

One commit, `Import procetcd from floatdrop/grpcproc v0.17.0`. `etcd.go`,
`etcd_test.go` and `internal_test.go` are v0.17.0's with `grpcproc`
renamed `proc` and `grpcprocetcd` `procetcd`, except what D2 and D5
remove or change, and what proc's v0.1.0 changed under the tests, each
named in the commit message. `names.go` and its two tests are not
imported. The tests' nodes take `Config.DialOptions` as a function of the
peer, as proc's now is; the test of nodes that find each other sends a
message between them, and proc's test messages are internal to proc, so
it sends one of protobuf's well-known types. `CLAUDE.md` gains the layout
and the architecture, and `docs/DESIGN.md` begins, with what the
imported comments carried that is rationale.

Done when:
- the gate passes: `test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... && go test -race -count=1 ./...`;
- `go test -list '.*' ./...` lists v0.17.0's tests of `etcd.go`, the
  thirteen of `etcd_test.go` and `internal_test.go`;
- coverage is measured, and held at 100% from Phase 2.

## Phase 2: the safety net

- `docs/INVARIANTS.md`: what the package promises, a section each, with
  the code that keeps it and the tests that fail when it is broken on
  purpose, and `scripts/invariants.sh` checking every section has a guard.
  Candidates: an older incarnation never replaces a newer one's record, a
  registration that comes meanwhile included; an instance that was
  replaced does not take its name back; a lost lease registers again,
  every retry interval, through failures; a withdraw revokes the lease
  once `keep` has stopped, so the key goes at once, and with etcd out of
  reach returns at its context's end, the key going with the TTL;
  `Watch` reports every registered node up, then each put as up and each
  delete as down with the incarnation that left, and a broken watch lists
  again and reports the incarnations that changed meanwhile; a watch
  nobody reads ends with its context; `Resolve` of a node not registered is
  `ErrNotRegistered`; nodes drop their links to a node whose lease ends.
- Mutation testing, proc's two passes (gremlins v0.7.0 and
  `scripts/mutate.sh`), with `testdata/mutation/equivalent.txt`, and the
  weekly job.
- The nightly stress run (D7). The tests take a free port by closing a
  listener before etcd binds it, which another process may take
  meanwhile (`freeURL`): a test that starts etcd tries again, or listens
  where nothing else can.
- Coverage at 100%, and CI fails below it.

Done when: every invariant has a guard, both passes leave no unexplained
survivor, and coverage is 100%.

## Phase 3: audit and shrink

Each exported identifier earns its place: something an application cannot
write in a few lines over proc and etcd's client, or would get wrong. Each
kept one has its reason in `docs/DESIGN.md`, and each removed one a line
in `CHANGES.md` saying how to move.

1. Audit: `Register`'s shape (Q1); `Members`, beside proc's
   `Node.Members`, which lists the nodes the `Membership` reports;
   `WithTTL`, `WithRetry` and `WithLogger`; `ErrNotRegistered` and
   `ErrSuperseded`; and `alive`'s check that the lease was kept alive
   within three quarters of its TTL, which made a node's names lost before
   etcd could give them to another, and which membership may not need
   without names (D2).
2. Fix what v0.17.0 let through, each with a test and a section of the
   map, as the import's review finds it. Known already: the list after a
   broken watch compares incarnations only, so a node that registered
   again meanwhile, the same incarnation with other metadata, is not
   reported, and `Node.Members` keeps the old metadata; and `list` keys
   members by their record's name, `follow` by their key, so a record
   whose name is not its key is reported down and up at each list. The
   review of the import found more: `Register` discards `json.Marshal`'s
   error, which `encoding/json/v2` returns for metadata or an address that
   is not valid UTF-8, with half a record that it then publishes; a lease
   `alive` gives up on for its three-quarters check is still live in etcd,
   with the key under it, yet `keep` stores it as 0, so a withdraw then
   revokes nothing and the key stays until the TTL; a second withdraw
   revokes a lease that is gone and fails, which v0.17.0's test asserts;
   `WithTTL` of zero or less makes the three-quarters check fire at once,
   so the node registers again every retry interval, and one under etcd's
   minimum, which etcd raises, makes it fire between keepalives, as it
   counts from the TTL asked for, not the one granted; and `Register`
   takes an empty address, which `Resolve` then refuses.
3. `CHANGES.md` for v0.1.0: how to move from
   `github.com/floatdrop/grpcproc/etcd` v0.17.0, the release that goes
   with grpcproc v0.17.0, from which proc's notes start, and what was
   fixed.

Done when: every exported identifier is kept for a reason
`docs/DESIGN.md` gives, or gone with a line in `CHANGES.md`, and the gate,
coverage, both mutation passes and the map are as Phase 2 left them.

## Phase 4: documentation

1. The README: what the package does, and a whole program: a proc node
   whose `Resolver` and `Membership` are a `Cluster`, registered after
   `Start` and withdrawn after `Stop`.
2. The package's doc, which `go doc` and pkg.go.dev show.
3. `docs/DESIGN.md`: why a lease and not just the links; incarnations, and
   why an older one never replaces a newer; the hosts' clocks, which
   incarnations taken from start times need to agree.
4. The site's Cluster page, which names an etcd lease as what settles a
   node's absence, links the module.

Done when: the README's program is one the tests run against an etcd of
their own, and each claim of the README, the package's doc and
`docs/DESIGN.md` has been checked against the code.

## Phase 5: release

`RELEASING.md`, as actor's. v0.1.0 is tagged when:
- no question is left open;
- every invariant has a guard, both mutation passes are clean, and the
  stress run passes;
- what cites this file stands without it, since it is deleted at the tag;
- the site's prerelease note for the module goes.

## After: global names

proc's `Names` looks a name up; who holds it is the store's to keep (D2).
A later step designs claims over proc's `Wait` and `Exit`, beside groups
and leader, which the roadmap lists after etcd. v0.17.0's `etcd/names.go`,
and the "Global names" of its `etcd/README.md`, are where it starts.
