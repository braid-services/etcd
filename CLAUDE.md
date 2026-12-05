# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/etcd`, package `procetcd`, keeps a braid.services/proc
cluster's membership in etcd: a node registers under a lease it keeps
alive, peers resolve its address from there, and when the lease ends
every node that watches the cluster drops its links to it.

The code came from floatdrop/grpcproc v0.17.0's etcd module, which is
frozen: nothing is fixed there. [`PLAN.md`](PLAN.md) is the plan.
Its decisions are settled; its phases say what comes next and when each is
done. Read it before starting work, and keep it current: an open question
that is settled moves into the decisions table, and a phase's step that
changes is changed there first.

The package is `etcd.go`: `Cluster`, `New` and its options, `Register`
(over `publish`, `claim`, `keep` and `alive`), `Resolve`, `Members` and
`Watch` (over `follow`). `etcd_test.go` tests it from outside against an
etcd the test process runs (`startEtcd`, over etcd's `embed`), and proc
nodes over real TCP (`node`); `internal_test.go` reaches what a healthy
etcd never does, through fakes wrapped around a real client (`faultKV`,
`faultLease`, `scriptedWatcher`) handed to `newCluster`.
`docs/DESIGN.md` is why each part is as it is.

## Working rules

- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc and etcd's
  client** (D4); for the tests, etcd's server, and the gRPC and protobuf
  that proc's API takes. What procetcd needs of proc is changed in proc,
  in github.com/braid-services/proc, not worked around here.
- **Names seen from Go say `procetcd`**: the package, and error prefixes
  `procetcd: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner records.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go test -race -count=1 -run '^TestWatch$' .          # one test
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && go test -race -count=1 ./...
```

To work on procetcd and proc together, a `go.work` (ignored by git) in
this directory with `use . ../proc` builds against the proc checkout
beside it.

## Architecture

**A node is a key under a lease.** `Register` grants a lease of the TTL
(`WithTTL`, 10s by default) and puts `<prefix>/nodes/<name>` under it, a
JSON record of the node's name, incarnation, address and metadata, by a
compare-and-swap on the key's revision (`claim`), which refuses with
`ErrSuperseded` while a newer incarnation's record is there. `keep` keeps
the lease alive (`alive`); a lease lost, because etcd let it end or no
keepalive was answered within three quarters of the TTL, is registered
again every retry interval (`WithRetry`, 1s), until that works, until the
withdraw, or until a newer incarnation is found registered. The withdraw
stops `keep`, waits for it until its ctx is done, and revokes the lease,
which deletes the key.

**Membership is a list, then a watch.** `Watch` lists the prefix and
reports each node up, then watches it from the next revision: a put is a
member up, a delete a member down with the incarnation of the value it
deleted, or 0 when that cannot be read. A watch that breaks is followed by
a list every retry interval until one works, whose difference from what
was known, by incarnation, is reported, then a watch from that list's
revision. Each send gives up when the watch's ctx is done. `Resolve` reads
the node's key.

## Testing strategy

- **A real etcd per test.** `startEtcd` runs one in the test process, on
  free ports, in `t.TempDir()`. Leases run on etcd's clock and real
  sockets, so there is no `testing/synctest`: a test waits for what it
  expects with a deadline, and polls etcd where nothing tells it (D7).
- **Fakes reach the errors.** `newCluster` takes the client's `KV`, `Lease`
  and `Watcher` separately, so `internal_test.go` wraps a real client and
  fails, delays or scripts what it chooses.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
