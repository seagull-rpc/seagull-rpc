# Cost of RPC access checks

December 30, 2026 · TERRA · Linux amd64 · Intel Xeon E5-2690 v4 · Go 1.27.5 · `GOMAXPROCS=8`

The benchmark measures one in-memory `Endpoint.Allows("Books.Read")` call. The baseline uses a separate snapshot from before role support. The measurement excludes networking, handler execution, role-change synchronization, database access, and authentication. [RPC benchmarks across three transports](benchmarks-transports/optimized/README.md)

## Connection permissions

Both versions have one allow rule and no role restrictions. The baseline used `PermissionAllowList`. The updated implementation calls `rpc.AllowOnly`. Both check the same method against the same rule.

| Rule | Result | Before, ns/op | After, ns/op | Change in time |
| --- | --- | ---: | ---: | ---: |
| `Books.Read` | Method allowed | 46.66 | 20.11 | −56.9% |
| `Books` | Service allowed | 47.92 | 44.28 | −7.6% |
| `Journal` | Denied | 48.66 | 42.66 | −12.3% |

The updated implementation reads an immutable rule table through an atomic pointer. An exact method match returns immediately. Service name parsing is needed when there is no method rule. The read measurement excludes replacing the table during a write. [Implementation](../rpc/permission.go)

## Connection permissions and roles

In all three cases, the connection uses `AllowOnly("Books.Read")` and the registry requires the `reader` or `admin` role. The benchmark reads the role from active session storage. The baseline had no equivalent for this mode.

| Rule `RequireRoles` | Role | Result | Median, ns/op |
| --- | --- | --- | ---: |
| `Books.Read` | `reader` | Allowed | 63.46 |
| `Books` | `reader` | Allowed | 92.34 |
| `Books.Read` | `guest` | Denied | 66.22 |

All runs report **0 B/op and 0 allocs/op**. In the first table, the connection permission rejects the call. In the second, the next step rejects it while checking the role.

## Method and reproduction

Both versions were precompiled with `go test -c`. The first table uses seven pairs of runs with alternating order. The second uses seven repetitions of the updated test. Each sub-benchmark ran for 300 ms. The tables give medians of seven measurements and percentage changes use the ratio of medians. Monero mining was paused during measurements and resumed afterward.

Run from the `seagull-rpc` root to reproduce both scenarios with the current API.

```sh
GOMAXPROCS=8 go test -run '^$' -bench '^Benchmark(Method|Role)Access$' \
  -benchmem -benchtime=300ms -count=7 ./rpc
```

- The older benchmark used `go test -overlay` in the historical tree. [Current test](../rpc/permissionbench_test.go) · [Test for the older API](benchmarks-access/before_test.go.txt)
- Source checksums for the versions under test. [Before](benchmarks-access/before.sha256) · [After](benchmarks-access/after.sha256)
- Raw results. [Before](benchmarks-access/before.txt) · [After](benchmarks-access/after.txt) · [Role checks](benchmarks-access/roles.txt)
