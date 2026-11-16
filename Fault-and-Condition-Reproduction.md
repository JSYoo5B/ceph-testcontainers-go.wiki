# Fault and condition reproduction

Condition steps reproduce an operational situation the SUT must survive: a
down, frozen or slow OSD, held recovery, a slow or cut network path, a failing
device, a full cluster, a scrub error, a fenced or frozen client, a refused
connection mode. Each step returns a handle whose `Restore` or `Resume` undoes
it, so the test can check the SUT both during and after the condition. Fault
injection exists to reproduce conditions, not to stress the cluster.

Each scenario follows the same shape: the **goal** of the test, the
**fixture** it builds independently of the system under test (SUT), the
**hand-off** of connection details to the SUT, an optional **condition** step
that reproduces an operational situation, the **verification** of the
collaborator's state after the SUT ran, and **cleanup**.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the common fixture below (`cluster`,
`client`, `observer`). Every snippet on this page compiles against the current
API; replace the command-line writers with your own client in a real test.

The packages split the work:

- [`fault`](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/fault/README.md)
  changes how a container or a path behaves: `Pause`, `ApplyCPULimit`,
  `InterruptNetwork`, `ApplyNetworkProfile`, `ApplyZoneProfile` and the
  one-shot `InjectObjectDataError`.
- [`fault/blockio`](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/fault/blockio/README.md)
  delays or fails the main device of an OSD it owns.
- [`override`](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/override/README.md)
  changes a policy or admission state: `AddBlocklist`, `SetOSDFlag`,
  `SetFullRatios`, `SetConfig`, `SetMessengerPolicy`, `SetDebugLevel` and
  `SetMGRModule`.
- [`ceph`](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/ceph/README.md)
  keeps the daemon controls (`Stop`, `Start`, `SetIn`), placement
  (`Pool.SetPlacement`, `Pool.OverridePGPrimary`), the scrub helpers and the
  read-only `Observer`.

`fault` handles are restored by the cluster's `Terminate`; `override`
handles are not, because the change ends with the disposable cluster. Every
`override` function returns a non-nil handle, so its `Restore` can be deferred
before the error is checked. A `fault` handle can be nil after a refusal, and a
non-nil one returned with an error must still be restored.

## Common fixture

```go
cluster, err := ceph.Run(ctx, ceph.DefaultImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
// The SUT's process runs in a client container with the cluster's
// configuration and admin keyring.
client, err := testcontainers.Run(ctx, ceph.DefaultImage, cluster.WithClient(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "app", Application: "rados", PGNum: 1, Replicas: 2,
}); err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
```

The scenarios use this helper, which waits until a health check is reported.
Health and placement reports lag behind the event that caused them, so poll
them under a deadline instead of asserting once.

```go
func waitForHealthCheck(ctx context.Context, cluster *ceph.Container, code string) error {
	observer, err := ceph.Observe(cluster)
	if err != nil {
		return err
	}
	for {
		health, err := observer.HealthDetails(ctx)
		if err != nil {
			return err
		}
		if _, ok := health.Checks[code]; ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
```

## Keep an OSD down without data movement

Stop an OSD process while `noout` keeps it in, so the SUT sees degraded PGs
but no backfill starts. Peers see closed connections at once; the MON marks
the OSD down after the heartbeat grace.

```go
baseline, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
// hold is never nil: after a refusal its Restore does nothing.
defer hold.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
osd := osds[0]
timeout := 10 * time.Second
if err := osd.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
if err := waitForHealthCheck(ctx, cluster, "OSD_DOWN"); err != nil {
	t.Fatal(err)
}
// Degraded reads and writes; the MON does not mark the OSD out, so no data
// moves. HealthDetails also reports PG_DEGRADED and OSDMAP_FLAGS.
if err := osd.Start(ctx); err != nil {
	t.Fatal(err)
}
if err := hold.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// WaitForClean compares OSD counts; the baseline pins the native UUIDs, so a
// replacement registered under the same ID does not pass.
states, err := observer.OSDStates(ctx)
if err != nil {
	t.Fatal(err)
}
result, err := expect.OSDs{Select: baseline, Up: true, In: true, Exact: true}.Evaluate(states)
if err != nil {
	t.Fatal(err)
}
if !result.Matched {
	t.Fatal(result)
}
```

`Start` does not wait for the OSD to be up and in; `WaitForClean` waits for
the owned OSD counts and for every PG to be `active+clean`. To move data off a
running OSD instead, call `SetIn(ctx, false)` on its handle, wait with
`observer.WaitForPGClean` (`WaitForClean` cannot pass while an owned OSD is
out), and mark it in again.

## Freeze an OSD so clients hit their own timeouts

`fault.Pause` freezes every process of a container as `docker pause` does.
Sockets stay open, so peers see silence instead of a closed connection.
Holding `nodown` keeps the frozen OSD up, so clients keep sending to it.

```go
hold, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoDown, true)
defer hold.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
pause, err := fault.Pause(ctx, cluster, osds[1])
if pause != nil {
	defer pause.Resume(context.Background()) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
// ... the SUT writes to "app" with rados_osd_op_timeout set in its client.
// Its operations fail with ETIMEDOUT (errno 110), and a primary that waits for
// the frozen replica reports SLOW_OPS after osd_op_complaint_time (30 s).
// A frozen primary reports nothing itself: pick the role of the frozen OSD
// with "ceph osd map" or Pool.OverridePGPrimary.
if err := waitForHealthCheck(ctx, cluster, "SLOW_OPS"); err != nil {
	t.Fatal(err)
}
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

- Without `nodown`, peers report the frozen OSD down after the heartbeat
  grace (20 s). The MON needs `mon_osd_min_down_reporters` (2) reporters, so in
  a two-OSD cluster set it to 1 in section `mon` with `override.SetConfig`.
- The control container and an already paused container are refused.
  `Resume` is idempotent and retryable, and `Terminate` resumes what is still
  paused.
- A paused MDS stops sending beacons and the MON fails over to a standby; see
  [Make a daemon drop or delay messages](#make-a-daemon-drop-or-delay-messages)
  for an MDS that stays active while it ignores clients.

## Slow an OSD without silencing it

`fault.ApplyCPULimit` lowers the CPU bandwidth of a running daemon or client
container without restarting it. The process keeps its identity, memory and
connections; it answers late instead of not at all.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
limit, err := fault.ApplyCPULimit(ctx, cluster, osds[0], fault.CPULimit{NanoCPUs: 250_000_000})
if limit != nil {
	defer limit.Restore(context.Background()) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
before, err := limit.Status(ctx)
if err != nil {
	t.Fatal(err)
}
// ... run the SUT against the slow OSD ...
after, err := limit.Status(ctx)
if err != nil {
	t.Fatal(err)
}
if after.ThrottledPeriods <= before.ThrottledPeriods {
	t.Fatal("the OSD was not throttled during the workload")
}
if err := limit.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

A slow reply alone does not show that the limit caused it; rising throttling
counters from `cpu.stat` do. The call needs cgroup v2 with the cpu controller
enabled for the container and `cat` in its image; an engine without that is
refused with `ceph.ErrEnvironmentUnavailable` before anything changes.
`Restore` puts the previous setting back and refuses a paused or restarted
container, so restore before stopping or pausing the target.

## Hold a pool relocation mid-flight

Create the state in which PGs have moved to new OSDs but objects are still being
recovered, and test client I/O against it.

```go
cluster, err := ceph.Run(ctx, ceph.DefaultImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(
		ceph.OSDConfig{DeviceClass: "fast"},
		ceph.OSDConfig{DeviceClass: "slow"},
	)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
app, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "app", Application: "rados", Replicas: 1, DeviceClass: "fast",
})
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
// ... write objects with the client
for _, flag := range []ceph.OSDFlag{ceph.OSDFlagNoBackfill, ceph.OSDFlagNoRecover} {
	hold, err := override.SetOSDFlag(ctx, cluster, flag, true)
	defer hold.Restore(context.Background())
	if err != nil {
		t.Fatal(err)
	}
}
if err := app.SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "slow"}); err != nil {
	t.Fatal(err)
}
// Pool.PGs now reports up/acting on the slow OSD with most PGs in
// active+recovery_wait+degraded. Reads of old objects trigger on-demand
// recovery and succeed; new writes succeed.
// Restore both flags, then poll Pool.PGs until every PG is active+clean on the
// slow OSD (WaitForClean alone can pass before the new mapping is reported).
```

`nobackfill` alone does not stop log-based recovery of small PGs, so hold
both flags. `SetPlacement` never deletes a rule: moving the pool back with
`app.SetPlacement(ctx, ceph.PoolPlacement{DeviceClass: "fast"})` reuses its
original rule.

## Aim a fault at the OSD that serves a PG

`Pool.OverridePGPrimary` makes a chosen OSD of a PG's acting set its acting
primary through a `pg-upmap-primary` entry. Replica placement is unchanged;
only the order of the acting set changes. A test can then stop or freeze the
OSD that really serves the SUT's objects.

```go
pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "served", Application: "rados", PGNum: 1, Replicas: 2,
})
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}
snapshot, err := pool.PGs(ctx)
if err != nil {
	t.Fatal(err)
}
pg := snapshot.PGs[0]
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
var target *ceph.OSDContainer
for _, osd := range osds {
	if osd.ID != pg.ActingPrimary && slices.Contains(pg.Acting, osd.ID) {
		target = osd
	}
}
if target == nil {
	t.Fatalf("no secondary in the acting set: %+v", pg)
}
primary, err := pool.OverridePGPrimary(ctx, ceph.PGPrimary{
	PG: pg.PGID, OSD: target, RaiseMinCompatClient: true,
})
if primary != nil {
	defer primary.Restore(context.Background())
}
if err != nil {
	t.Fatal(err)
}
// target now serves the PG. Stop or pause it: once it is down, a survivor
// serves the PG.
```

The call returns once the OSD map, `pg query` and `Pool.PGs` agree on the new
primary. `RaiseMinCompatClient` lets it raise `require_min_compat_client` when
the cluster is below what `pg-upmap-primary` needs; `Restore` lowers it again.
It does not prove that the SUT's client already holds the new map (an older
map is redirected by the OSDs), and CRUSH, weight or balancer changes can move
the primary again.

## Delay or drop the packets of one OSD

`fault.ApplyNetworkProfile` applies the kernel's netem qdisc to the packets a
container sends on one cluster bridge. Ceph does not know about it: sessions
stay up and peers see answers late. It is an opt-in extension: the profile
names a helper image, such as `fault.NetemHelperImage`, which alone runs with
`NET_ADMIN` in the target's network namespace.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
ip, err := client.ContainerIP(ctx)
if err != nil {
	t.Fatal(err)
}
slow, err := fault.ApplyNetworkProfile(ctx, cluster, osds[0], fault.NetworkProfile{
	HelperImage: fault.NetemHelperImage,
	Plane:       ceph.PublicNetworkPlane,
	Peer:        netip.MustParseAddr(ip),
	Delay:       200 * time.Millisecond,
	Jitter:      20 * time.Millisecond,
})
if slow != nil {
	defer slow.Restore(context.Background()) // also when err is not nil
}
if err != nil {
	t.Fatal(err)
}
status, err := slow.Status(ctx)
if err != nil || !status.Applied {
	t.Fatalf("profile: %+v, %v", status, err)
}
// osd.0's replies to this client are delayed by at least 200 ms; other
// clients and the OSD's peers are not.
```

The same profile selects and shapes in several ways:

| Field | Effect |
| --- | --- |
| `Peer`, `PeerPort`, `Peers` | Only packets to those addresses (and TCP ports) are shaped; up to `fault.MaxNetworkPeers` entries |
| `Loss` | Drops a percentage; `Loss: 100` with a peer cuts one direction of one path |
| `Rate`, `QueueLimit` | Limits the selected packets to a `fault.NetworkRate` from 64 Kbit/s to 10 Gbit/s |
| `Reorder`, `Duplicate`, `Corrupt` | `fault.NetworkPacketFault` percentages; `Reorder` needs a `Delay` |
| `Direction` | `fault.Outbound` (default), `fault.Inbound` (applied at each peer's endpoint) or `fault.BothDirections` |
| `Phase: fault.ConnectionSetup` | Only TCP segments with SYN set: established sessions keep working, new connections fail |

- With `Loss: 100` a request can still arrive while its reply is lost. Read
  the outcome back with another client before treating an operation as
  failed.
- The receiving kernel repairs reordered, duplicated and corrupted segments
  before Ceph sees the bytes. A correct Ceph result proves nothing about the
  fault; compare the receiver's TCP counters from `/proc/net/netstat` and
  `/proc/net/snmp` before and after a bounded window.
- A missing helper image, capability or kernel option is refused before the
  target changes (`fault.ErrNetemImageUnsupported`,
  `fault.ErrNetemPermissionDenied`, `fault.ErrNetemKernelUnsupported`); there is
  no fallback. Host-network clusters are refused.
- The lease ends with the interface: a target that stops, restarts or loses
  the bridge comes back unshaped and `Status` reports `Gone`.

To slow a replication link between two clusters, apply the lease on the
source cluster to a source OSD with `Peer` set to the mirror daemon's address;
see [[RBD Mirror]] and [[CephFS Mirror]]. RGW zone links have their own
helpers on [[RGW Multisite]].

## Cut one network endpoint

`fault.InterruptNetwork` disconnects one container from one cluster bridge
without stopping it. `Restore` reconnects the same addresses, so the address
Ceph advertised stays valid. With a separate cluster network, cutting an OSD's
cluster plane keeps its public listener while replication and heartbeats fail.

```go
cluster, err := ceph.Run(ctx, ceph.DefaultImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)),
	ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithSeparateClusterNetwork()),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
cut, err := fault.InterruptNetwork(ctx, cluster, osds[0], ceph.ClusterNetworkPlane)
if cut != nil {
	defer cut.Restore(context.Background())
}
if err != nil {
	t.Fatal(err)
}
// With three OSDs on separate hosts the MON marks osd.0 down after
// osd_heartbeat_grace, and the OSD exits ("rebind cluster_messenger failed").
if err := waitForHealthCheck(ctx, cluster, "OSD_DOWN"); err != nil {
	t.Fatal(err)
}
if err := cut.Restore(ctx); err != nil {
	t.Fatal(err)
}
if err := osds[0].Start(ctx); err != nil {
	t.Fatal(err)
}
```

- `PublicNetworkPlane` on a `WithClient` container cuts the client off the
  whole cluster; on two MONs of a five-MON cluster the other three keep
  quorum. With a single bridge both planes select the same endpoint.
- `Restore` does not restart an OSD that exited, and an interrupted MON cannot
  `Start` until `Restore` reattaches it.
- Docker publishes the container's ports again on `Restore`, so a random host
  port can change: resolve mapped ports again afterwards.
- Bridge mode only. `Terminate` restores owned interruptions; restore a
  caller-owned container's endpoint before removing it.

## Partition logical zones of one cluster

`ceph.WithZoneConfig` places a cluster's daemons and clients in logical
availability zones behind a routed boundary that the fixture owns, and
`fault.ApplyZoneProfile` delays, rate-limits or cuts what one zone's router
forwards on one plane. Paths within a zone keep working.

```go
zones := ceph.ZoneConfig{}.WithZones("a", "b").WithQuorumZone("a").WithHelperImage(fault.NetemHelperImage)
layout := ceph.ClusterConfig{}.WithInitialOSDs(
	ceph.OSDConfig{Zone: "a", Host: "a-0"}, ceph.OSDConfig{Zone: "a", Host: "a-1"},
	ceph.OSDConfig{Zone: "b", Host: "b-0"},
).WithPoolDefaults(2, 1)
cluster, err := ceph.Run(ctx, ceph.DefaultImage, ceph.WithZoneConfig(zones), ceph.WithClusterConfig(layout))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
client, err := testcontainers.Run(ctx, ceph.DefaultImage, cluster.WithClient(), cluster.WithZone("a"), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, client)
if err != nil {
	t.Fatal(err)
}
if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{
	Name: "regional", Replicas: 2, MinSize: 1, FailureDomain: "zone",
}); err != nil {
	t.Fatal(err)
}
for _, zone := range []string{"a", "b"} {
	lease, err := fault.ApplyZoneProfile(ctx, cluster, zone, fault.NetworkProfile{
		HelperImage: fault.NetemHelperImage, Plane: ceph.PublicNetworkPlane, Loss: 100,
	})
	if lease != nil {
		defer lease.Restore(context.Background())
	}
	if err != nil {
		t.Fatal(err)
	}
}
// The zones are partitioned on the public plane. With two OSD hosts in the
// quorum zone and size 2/min_size 1, zone b's OSD is marked down after about
// osd_heartbeat_grace and zone a keeps acknowledging writes.
```

Each packet is shaped once, by the router of the zone it leaves, so a profile
per zone covers each direction once. `ApplyZoneProfile` refuses to shape while
any container on a configured plane belongs to no zone. The
[regional zones guide](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/regional-zones.md)
describes the topology, membership rules and the expected Ceph behaviour.

## Slow or fail an OSD's device

`fault/blockio` owns a disposable OSD main device: a sparse backing file, a
loop device and a device-mapper mapping held by a privileged keeper container
from an explicitly built helper image. `Apply` installs a bounded delay or an
EIO table; `Restore` puts the linear table back.

```go
// The helper image is built locally from the blockio extension source.
backend, err := blockio.Run(ctx, os.Getenv("CEPH_TEST_BLOCKIO_HELPER_IMAGE"),
	blockio.WithConfig(blockio.Config{Size: 1 << 30}))
if backend != nil {
	// Registered first, so it runs after the cluster's cleanup.
	t.Cleanup(func() {
		if err := backend.Terminate(context.Background()); err != nil {
			t.Errorf("release block device: %v", err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}
cluster, err := ceph.Run(ctx, ceph.DefaultImage,
	ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)),
	ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
osd, err := backend.AttachOSD(ctx, cluster)
if err != nil {
	t.Fatal(err)
}
if err := backend.Apply(ctx, blockio.Profile{Delay: 250 * time.Millisecond}); err != nil {
	t.Fatal(err)
}
// ... the SUT's operations served by the OSD are slow.
if err := backend.Restore(ctx); err != nil {
	t.Fatal(err)
}
_ = osd
```

- Choose exactly one positive whole-millisecond `Delay` (at most
  `blockio.MaxDelay`) or `EIO: true`. A successful `Apply` confirms the
  installed table, not that a client experienced it.
- An EIO table can abort the OSD, and clients may see bounded timeouts rather
  than an EIO response. `Restore` does not restart an OSD that exited: start
  it separately, wait for clean state and verify old and new data with the
  client under test.
- The Docker host must already expose loop and device-mapper controls and
  register the targets; the fixture loads no kernel module. Missing host
  facilities are `ceph.ErrEnvironmentUnavailable`.
- Start the backend before the cluster and terminate the cluster before the
  backend. Keep a non-nil backend returned with an error and retry its
  cleanup.

## Make a daemon drop or delay messages

Ceph's messenger fault options, set with `override.SetConfig`, make a daemon
drop or delay messages from one kind of peer. The daemon stays up and keeps
talking to the MON. They need no privileges and work on host networking.

```go
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
// osd.1 drops client messages but keeps talking to its peers.
hold, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{
	Section: fmt.Sprintf("osd.%d", osds[1].ID),
	Name:    "ms_blackhole_client",
	Value:   "true",
})
defer hold.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
// Operations whose acting primary is osd.1 time out in the client.
```

| Option | Effect |
| --- | --- |
| `ms_blackhole_client`, `_osd`, `_mon`, `_mds`, `_mgr` | The daemon discards messages to and from that kind of peer; the connection stays open |
| `ms_inject_delay_type`, `ms_inject_delay_probability`, `ms_inject_delay_max` | Delays messages from the listed peer kinds by up to the given seconds |
| `osd_debug_inject_dispatch_delay_duration`, `osd_debug_inject_dispatch_delay_probability` | Delays each operation inside the OSD, so it runs a write after its client gave up |

- `Section` selects all daemons of a kind (`osd`) or one daemon (`osd.1`). On
  one OSD only operations whose acting primary is that OSD are affected; find
  it with `ceph osd map` or aim it with `Pool.OverridePGPrimary`.
- `ms_blackhole_client` on the active MDS makes it ignore clients while it
  keeps sending beacons, so no failover happens.
- Never set `ms_blackhole_client` on MONs (`mon`, `mon.<name>` or `global`):
  the fixture's CLI is a client, so nothing can undo it. Avoid it on MGRs, and
  do not set `ms_blackhole_*` in the `client` section, which the fixture's CLI
  reads.
- `SetConfig` verifies the stored entry, not its effect. Open a new client
  connection for each fault phase.

The
[fault injection guide](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/fault-injection.md#dropping-or-delaying-messages)
explains the dispatch delay timing and how to tell a run write from a
discarded one.

## Fill the cluster with low full ratios

```go
change, err := override.SetFullRatios(ctx, cluster, ceph.FullRatios{
	NearFull: 0.0001, BackfillFull: 0.0002, Full: 0.0003,
})
// change is never nil: restore it also after a partial apply.
defer change.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
if err := waitForHealthCheck(ctx, cluster, "OSD_FULL"); err != nil {
	t.Fatal(err)
}
// Ordinary RADOS writes now wait. A librados write with the FULL_TRY
// operation flag fails with ENOSPC (errno 28) instead; reads still work.
if err := change.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

The cluster needs a little existing data for the OSDs to cross the thresholds,
and success verifies the map, not the OSD reports, so wait for the health
check. Ratios are stored as float32: compare against `observer.FullRatios`, not
your float64 literals. To test only `OSD_NEARFULL` or `OSD_BACKFILLFULL`, lower
only those ratios (for example `NearFull: 0.0001, BackfillFull: 0.90, Full: 0.95`);
ordinary writes still succeed in those states. Setting `FULL_TRY` is the
client's job; the module adds no client SDK.

Test a full cluster with lowered ratios rather than by filling a device: an
unpaced burst into a small OSD can make BlueStore's allocator abort the OSD
before the next report raises `OSD_FULL`.

## Reproduce a scrub inconsistency and repair it

`fault.InjectObjectDataError` makes one replica of one object unreadable for
scrub and recovery through Ceph's `injectdataerr`. No disk is touched and no
OSD stops.

```go
// The "app" pool of the common fixture: replicated, one PG, two replicas, and
// the object "victim" exists.
var mapping struct {
	PGID          ceph.PGID `json:"pgid"`
	Acting        []int     `json:"acting"`
	ActingPrimary int       `json:"acting_primary"`
}
out, err := cluster.Ceph(ctx, "osd", "map", "app", "victim", "--format", "json")
if err != nil {
	t.Fatal(err)
}
if err := json.Unmarshal(out, &mapping); err != nil {
	t.Fatal(err)
}
if len(mapping.Acting) != 2 || !slices.Contains(mapping.Acting, mapping.ActingPrimary) {
	t.Fatalf("expected a primary and a secondary: %+v", mapping)
}
replica := mapping.Acting[0]
if replica == mapping.ActingPrimary {
	replica = mapping.Acting[1]
}
if err := fault.InjectObjectDataError(ctx, cluster, "app", "victim", replica); err != nil {
	t.Fatal(err)
}
if err := cluster.DeepScrubPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
objects, err := observer.PGInconsistencies(ctx, mapping.PGID)
if err != nil {
	t.Fatal(err)
}
if !slices.ContainsFunc(objects, func(o ceph.InconsistentObject) bool {
	return o.Namespace == "" && o.Name == "victim" && slices.Contains(o.UnionShardErrors, "read_error")
}) {
	t.Fatalf("deep scrub did not report a read error for victim: %+v", objects)
}
if err := waitForHealthCheck(ctx, cluster, "PG_DAMAGED"); err != nil {
	t.Fatal(err)
}
if err := cluster.RepairPG(ctx, mapping.PGID); err != nil {
	t.Fatal(err)
}
```

After the repair the health checks clear, and a new `DeepScrubPG` reports no
inconsistency.

- Inject into a replica, not the primary: an error on the primary leaves
  client reads working and the next deep scrub reports nothing.
- The pool must be replicated and use BlueStore OSDs.
- The injection lives in OSD memory until repair or an OSD restart. There is
  no handle, and `Terminate` does not undo it.
- With `noscrub` or `nodeep-scrub` held, `DeepScrubPG` and `RepairPG` wait
  until their deadline. `PGInconsistencies` reads the last deep scrub; it does
  not start one.

## Fence one client session

`override.AddBlocklist` blocklists one exact session (`IP:port/nonce`), so the
OSDs reject it while another session from the same host keeps working.

```go
// The SUT watches "sut-object", so its session address is listed. It can also
// come from the client itself (rados_getaddrs, go-ceph Conn.GetAddrs),
// rbd.ImageClients or a CephFS session.
watchers, err := observer.ObjectWatchers(ctx, "app", "", "sut-object")
if err != nil {
	t.Fatal(err)
}
if len(watchers) != 1 {
	t.Fatalf("watchers: %+v", watchers)
}
fence, err := override.AddBlocklist(ctx, cluster, watchers[0].Address, time.Minute)
// fence is never nil: after a refusal its Restore does nothing.
defer fence.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
// The fenced session's operations fail (ESHUTDOWN, errno 108, in librados).
entries, err := observer.BlocklistEntries(ctx)
if err != nil {
	t.Fatal(err)
}
_ = entries // the entry and its expiry
if err := fence.Restore(ctx); err != nil {
	t.Fatal(err)
}
// With librados both the existing session and a new connection recover.
```

Bare IPs, ranges, a zero nonce and existing entries are refused, and
`Restore` removes only its own entry. For RBD exclusive-lock handover, the
lock owner's address comes from `rbd.ImageClients` (see [[RBD]]); for a CephFS
session, from `session.List` (see [[CephFS]]).

## Detect a stuck watcher

A client that holds a watch and then stops responding blocks notifies on that
object until the OSD's `osd_client_watch_timeout` (30 seconds by default)
expires.

```go
// The process in client watches "notify-object" in the "app" pool.
pause, err := fault.Pause(ctx, cluster, client)
if pause != nil {
	defer pause.Resume(context.Background())
}
if err != nil {
	t.Fatal(err)
}
watchers, err := observer.ObjectWatchers(ctx, "app", "", "notify-object")
if err != nil {
	t.Fatal(err)
}
// The frozen client is still listed, and a notify from another client fails
// with ETIMEDOUT (errno 110) after its own timeout. Poll ObjectWatchers: after
// the watch timeout the list is empty and notifies complete at once.
_ = watchers
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

An expired watch does not blocklist its client; `BlocklistEntries` stays
unchanged. A caller-owned client container must be resumed before it is
terminated.

## Refuse a client's connection mode

`override.SetMessengerPolicy` changes the Messenger v2 connection modes
(`ceph.MessengerCRC`, `ceph.MessengerSecure`) that the running MONs, MGRs and
OSDs accept from clients. Daemons apply it to new connections without a
restart; established connections keep their mode, and connections between
daemons keep their defaults.

```go
secure := []ceph.MessengerConnectionMode{ceph.MessengerSecure}
policy, err := override.SetMessengerPolicy(ctx, cluster, ceph.MessengerPolicy{
	Monitors: secure, OSDs: secure,
})
// policy is never nil; after a partial failure it holds what was changed.
defer policy.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
osds, err := cluster.OSDs(ctx)
if err != nil {
	t.Fatal(err)
}
// Wait for the effective value before the SUT opens a new connection.
out, err := osds[0].AdminSocket(ctx, "config", "get", "ms_service_mode")
if err != nil {
	t.Fatal(err)
}
_ = out // {"ms_service_mode": "secure"}
// A client that offers only crc is refused at once by a MON (EACCES), but an
// OSD or MGR gives it no error and it retries until its own timeout.
if err := policy.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

A nil field keeps Ceph's default, which accepts both modes. A cluster started
with `ceph.MessengerV2Secure` refuses every policy. To change one daemon only,
use `override.SetConfig` with the policy's option (`ms_service_mode` or
`ms_mon_service_mode`) and the daemon name as `Section`. A client container's
own offer is set with `ClientContainerOptions.WithMessengerPolicy`. The
[Messenger client fixtures guide](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/messenger-client-fixtures.md)
lists the profiles for testing a Messenger client implementation.

## Raise one daemon's debug level around an operation

`override.SetDebugLevel` changes one runtime debug level (`debug_ms` or the
role's own subsystem) of one running OSD, MGR or MDS through its admin socket,
verifies the effective value and restores the prior one. It never touches the
central configuration database.

```go
level, err := override.SetDebugLevel(ctx, cluster, override.DebugLevelSetting{
	Daemon: "osd.0", Name: "debug_ms", Level: "10",
})
// level is never nil; an uncertain outcome must be restored as well.
defer level.Restore(context.Background())
if err != nil {
	t.Fatal(err)
}
// ... the one operation whose messages the test needs in the OSD log.
if err := level.Restore(ctx); err != nil {
	t.Fatal(err)
}
```

The window follows the daemon's incarnation: a restarted OSD, or an MDS or
MGR that respawns with a new GID, ends it as `target-changed` instead of being
restored. `level.Receipt()` records each outcome. Open the window right before
one operation; verbose logging changes its timing. Collecting the logs is
described on [[Verification and Diagnostics]].

MGR module overrides (`override.SetMGRModule`) and MGR failover are on
[[Manager Modules and Dashboard]].
CephFS-specific conditions (MDS read-only, session refusal, required client
features, fast eviction of a silent client) are on [[CephFS]], and links
between clusters on [[RBD Mirror]], [[CephFS Mirror]] and [[RGW Multisite]].
The
[fault injection guide](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/fault-injection.md)
lists every condition and how it is restored.

## References

- API reference: [pkg.go.dev](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go) or `go doc` on each package
- Repository: [README](https://github.com/JSYoo5B/ceph-testcontainers-go#readme)
  and [guides](https://github.com/JSYoo5B/ceph-testcontainers-go/tree/main/docs/guides)
- Purpose and scope: [API purpose and purpose tags](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/api-purpose.md)
