# Dispatch outcome: mddb /ready endpoint (card mddb-add-ready-endpoint-503-until-vector-a6da78)

## What changed

Commit `5d74cb2a` on `dispatch/20261209-090750-upstream-worthy-small-patch-in` (not pushed).

The card spec referenced upstream field names (`s.vectorLoad`, `progress()`,
`startupClock.healthHandler`, `needSnapshot`) that do not exist in this fork —
the equivalents here were used instead:

- `services/mddbd/routes.go` + `main.go` (early health mux): registered
  `GET /ready` and `GET /v1/ready` beside `/health`.
- `services/mddbd/http_handlers.go`: new `handleReady` — 503
  `{"status":"warming_up","phase":...,"vectorIndex":{"ready":bool,"progress":0..1|null}}`
  until (a) `s.Ready` (phase `init`), (b) vector index load finished — flat
  `VectorIndex.IsReady()` plus every entry in `VectorSearchers`
  (phase `vector_index`), and (c) on a follower, no snapshot apply in flight
  (phase `replication_snapshot`). 200 returns `{"status":"ready"}`.
  `/health` is untouched — still liveness/`warming_up` on `s.Ready` only.
- `services/mddbd/vector_handlers.go`: `loadVectorIndex` now resets and feeds
  `s.vectorLoadTotal`/`s.vectorLoadLoaded` atomics (per-collection granularity)
  so `vectorIndex.progress` is a real 0..1 fraction, `null` when unknown.
- `services/mddbd/main.go`: added the two atomic counters to `Server`.
- `services/mddbd/replication_client.go`: added `snapshotInProgress
  atomic.Bool` + `SnapshotInProgress()`, set for the whole
  `requestSnapshot` download+apply window (the fork has no persistent
  `needSnapshot` state — snapshot is requested reactively on
  `FailedPrecondition`, so the in-flight flag covers the unsafe window).
- `services/mddbd/endpoints_handlers.go`: advertised `/v1/ready` in the
  endpoint catalogue (keeps the TEST-002 catalogue↔routes invariant).
- `services/mddbd/ready_test.go`: new tests — 503→200 flip across
  `loadVectorIndex()`, `init` phase, follower `replication_snapshot` phase
  (flag stubbed), `/health` stays 200 while `/ready` warms, both route
  spellings registered.

## Verification

No Go toolchain on the host; ran in `podman run golang:1.27.1-alpine` with the
worktree mounted (`GOWORK=off`, matching CI):

- `go build ./...` — clean
- `go vet .` — clean
- `gofmt -l` on touched files — clean
- `go test -run 'TestHandleReady|TestReadyRoutes|TestHandleHealth|TestHealthIsServed|TestEveryAdvertised|TestRoutesRegister|TestAuthRoutes|TestWriteRoutes|TestUnknownPath|TestPprofIsOff'` — ok
- `go test -run 'TestReplication|TestRequestSnapshot|TestVectorStats|TestHandleVector'` — ok

## Notes / caveats

- During a *reload* (backup restore / vector-reindex re-running
  `loadVectorIndex`), searchers stay ready so `/ready` remains 200; the
  progress counters reset and report the new pass. Readiness does not flap on
  reload — deliberate, since indexes are additive and queries keep working.
- `vectorIndex.progress` is per-collection granularity, not per-vector.
- Card's NOTE stands: `flat,quantized` has zero Persistable checkpoint
  coverage (MEM-2025), so the vector rebuild this endpoint reports still
  recurs every boot on con01; `/ready` makes that window observable, it does
  not shorten it.

lessons:
- This fork has no `startupClock`/`vectorLoad`/`needSnapshot` — card specs written against upstream tradik/mddb need adapting to `s.Ready` + searcher `IsReady()` + `ReplicationClient.requestSnapshot`.
- No Go toolchain on idc02 host; `podman run -v $PWD:/src -w /src/services/mddbd -e GOWORK=off golang:1.27.1-alpine go test` works (image pulled fresh).
- `newHandlerTestServer` leaves vector searchers unready — ideal fixture for readiness-flip tests; `loadVectorIndex()` runs synchronously fine on the empty temp store.
