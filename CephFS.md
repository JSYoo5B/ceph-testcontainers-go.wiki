# CephFS

`cephfs.Run` starts a cluster with a filesystem and its MDS daemons;
`cephfs.Filesystems(cluster.Container)` returns the filesystems for the test.
The feature packages act on those filesystems: `cephfs/subvolume` prepares the
subvolumes, snapshots, clones and restricted principals the SUT mounts,
`cephfs/quiesce` pauses subvolumes for a consistent checkpoint,
`cephfs/snapschedule` adds snapshot schedules, and `cephfs/session` observes
client sessions and changes their limits. MDS failover, a read-only MDS and
client eviction are condition steps, and `cephfs/expect` evaluates an MDS
observation.

Each scenario follows the same shape: the **goal** of the test, the
**fixture** it builds independently of the system under test (SUT), the
**hand-off** of connection details to the SUT, an optional **condition** step
that reproduces an operational situation, the **verification** of the
collaborator's state after the SUT ran, and **cleanup**.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `fs`, `client`). Every snippet on this page compiles against the
current API; replace the command-line writers with your own client in a real
test.

## Helpers

The examples share a small helper that runs a command and fails the test on a
non-zero exit, and a helper that attaches a client container:

```go
import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func mustExec(t *testing.T, ctr testcontainers.Container, args ...string) string {
	t.Helper()
	code, reader, err := ctr.Exec(t.Context(), args, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("%v exited %d: %s", args, code, output)
	}
	return strings.TrimSpace(string(output))
}

func startClient(t *testing.T, cluster *cephfs.Container) testcontainers.Container {
	t.Helper()
	client, err := testcontainers.Run(t.Context(), ceph.DefaultImage,
		cluster.WithClient(), ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, client)
	if err != nil {
		t.Fatal(err)
	}
	return client
}
```

## Mount a filesystem with libcephfs in a client container

Ceph clients talk to the MON, the MDS and every OSD directly, so the client
must reach the addresses Ceph advertises. In the default bridge mode, run the
client in a container attached with `cluster.WithClient()` (admin credentials)
or `grant.Client.WithIdentity()` (one principal). The container needs the
client library you test; `ceph.DefaultImage` has Python libcephfs, and go-ceph
programs can run in any Linux image with `libcephfs` installed.

```go
const listRoot = `import cephfs, sys
fsname, root = sys.argv[1], sys.argv[2]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(mount_root=root.encode(), filesystem_name=fsname.encode())
try:
    d = fs.opendir('/')
    entry = fs.readdir(d)
    while entry:
        print(entry.d_name.decode())
        entry = fs.readdir(d)
    fs.closedir(d)
finally:
    fs.shutdown()
`

cluster, err := cephfs.Run(ctx, ceph.DefaultImage,
	cephfs.WithFilesystems(cephfs.Config{Name: "app-fs"}, cephfs.Config{Name: "logs"}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0] // sorted by name: app-fs
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "data"})
if err != nil {
	t.Fatal(err)
}
client := startClient(t, cluster)
t.Log(mustExec(t, client, "python3", "-c", listRoot, fs.FilesystemName, volume.Path))
```

Notes:

- With several filesystems, always pass `filesystem_name`; otherwise the client
  mounts Ceph's default filesystem.
- Each `python3` process opens a new session. Start a new process for each phase
  of a test (before and after a failure) so cached data cannot hide a problem.
- Long scripts can be copied once with `client.CopyToContainer` and run by path.
- No kernel or FUSE mount is used, so the client container needs no privileges
  or `/dev/fuse`.
- Creation refuses an existing name instead of relying on Ceph's idempotent
  create. `subvolume.Info`, `subvolume.Names` and `subvolume.GroupNames` read
  native state by name, including subvolumes the SUT created itself.
- For a native client in the test process, start the cluster with
  `ceph.WithHostNetwork()` on a Linux Docker host and pass the bytes from
  `cluster.ConnectionConfig(ctx)` to the client. See
  [Host network](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/host-network.md).

## Test quota enforcement (EDQUOT)

A subvolume's `SizeBytes` becomes the `ceph.quota.max_bytes` attribute of its
directory. libcephfs refuses a write that would cross the limit with `EDQUOT`
(errno 122), which the Python binding raises as `cephfs.DiskQuotaExceeded`.

```go
const quotaProbe = `import cephfs, errno, os, sys
fsname, path, size = sys.argv[1], sys.argv[2], int(sys.argv[3])
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_quota', 'true')
fs.mount(filesystem_name=fsname.encode())
fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
try:
    fs.write(fd, b'x' * size, 0)
    fs.fsync(fd, 0)
    print('written')
except cephfs.DiskQuotaExceeded as e:
    assert e.errno == errno.EDQUOT
    print('EDQUOT')
finally:
    fs.close(fd)
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "limited", SizeBytes: 1 << 20})
if err != nil {
	t.Fatal(err)
}
file := volume.Path + "/big"
if out := mustExec(t, client, "python3", "-c", quotaProbe, fs.FilesystemName, file, "2097152"); out != "EDQUOT" {
	t.Fatalf("2 MiB write into a 1 MiB quota: %s", out)
}
if err := volume.Resize(ctx, 8<<20); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", quotaProbe, fs.FilesystemName, file, "2097152"); out != "written" {
	t.Fatalf("write after resize: %s", out)
}
```

Notes:

- Quotas are enforced by the client from the usage it knows. A single write that
  would cross the limit fails reliably; many concurrent writers on several
  clients can overshoot before enforcement catches up.
- `BytesUsed` from `subvolume.Info` is recursive accounting and lags writes.
  Poll it until it reflects your data before testing that a resize below usage
  is refused.
- A group quota (`subvolume.GroupConfig.SizeBytes`) limits all subvolumes in
  the group; the smaller of the two limits applies.

## Give each subvolume its own restricted principal

Each tenant gets a namespace-isolated subvolume and a principal that can only
reach it. The client container attached with `grant.Client.WithIdentity()`
holds only that principal's keyring.

```go
const tenantProbe = `import cephfs, errno, os, sys
fsname, user, keyring, own, other = sys.argv[1:]
def mount(root):
    fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id=user)
    fs.conf_set('keyring', keyring)
    fs.conf_set('client_mount_timeout', '10')
    fs.mount(mount_root=root.encode(), filesystem_name=fsname.encode())
    return fs
fs = mount(own)
fd = fs.open('/owned', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
fs.write(fd, b'tenant data', 0)
fs.fsync(fd, 0)
fs.close(fd)
fs.shutdown()
try:
    mount(other)
except cephfs.Error as e:
    assert abs(e.args[0]) in (errno.EPERM, errno.EACCES), e
    print('denied')
else:
    raise AssertionError('mounted another tenant')
`

// fs as in "Mount a filesystem with libcephfs in a client container".
group, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: "tenants"})
if err != nil {
	t.Fatal(err)
}
volumes := map[string]*subvolume.Subvolume{}
for _, name := range []string{"tenant-a", "tenant-b"} {
	volumes[name], err = subvolume.Create(ctx, fs, subvolume.Config{
		Name: name, GroupName: group.Name, SizeBytes: 64 << 20, NamespaceIsolated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
}
grant, err := volumes["tenant-a"].Authorize(ctx,
	subvolume.AuthorizationConfig{ClientID: "tenant-a", Access: "rw"})
if err != nil {
	t.Fatal(err) // a non-nil grant may be partial; do not authorize the same ID again
}
tenant, err := testcontainers.Run(ctx, ceph.DefaultImage,
	grant.Client.WithIdentity(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, tenant)
if err != nil {
	t.Fatal(err)
}
out := mustExec(t, tenant, "python3", "-c", tenantProbe, fs.FilesystemName,
	grant.Client.User(), grant.Client.KeyringPath(), grant.Path, volumes["tenant-b"].Path)
if out != "denied" {
	t.Fatalf("tenant probe: %s", out)
}

// Revoke: new connections are refused, then established sessions are evicted.
if err := grant.Deauthorize(ctx); err != nil {
	t.Fatal(err)
}
if err := grant.EvictClients(ctx); err != nil {
	t.Fatal(err)
}
if err := grant.Client.Delete(ctx); err != nil { // optional
	t.Fatal(err)
}
```

Notes:

- `Authorize` needs a namespace-isolated subvolume and always creates a fresh
  principal; it never adopts an existing one. `Access` is `r` or `rw`.
- `subvolume.AuthorizedClients(ctx, fs, "tenant-a", "tenants")` lists the
  principals Ceph recorded for the subvolume.
- `Deauthorize` does not evict sessions that are already open; that is what
  `EvictClients` does, and it may blocklist the client's address. Test
  revocation with a new process. A principal left with no caps at all can
  time out during mount instead of failing with `EPERM`, so do not use a
  timeout alone as proof of revocation.
- The grant gives no layout, snapshot or root-squash administration
  capabilities. For other cap combinations, create the principal with
  `cluster.CreateClient` and `ceph.ClientCaps`.
- Deauthorize a grant before removing its subvolume, and terminate tenant
  containers before the cluster; `CleanupContainer` does this when the
  containers are registered after the cluster.

## Restore a subvolume from a snapshot clone

A test of a restore or migration feature needs a point-in-time copy that the
SUT can mount as an ordinary subvolume. `Subvolume.CreateSnapshot` freezes the
data, and `Snapshot.Clone` copies it into a new subvolume asynchronously;
`Clone.Wait` returns the new subvolume once Ceph finished copying.

```go
const putFile = `import cephfs, os, sys
fsname, path, data = sys.argv[1], sys.argv[2], sys.argv[3]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=fsname.encode())
try:
    fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    fs.write(fd, data.encode(), 0)
    fs.fsync(fd, 0)
    fs.close(fd)
finally:
    fs.shutdown()
`
const getFile = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
try:
    fd = fs.open(sys.argv[2], os.O_RDONLY)
    print(fs.read(fd, 0, 1 << 20).decode())
    fs.close(fd)
finally:
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
source, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "orders"})
if err != nil {
	t.Fatal(err)
}
mustExec(t, client, "python3", "-c", putFile, fs.FilesystemName, source.Path+"/ledger", "v1")
snapshot, err := source.CreateSnapshot(ctx, "before-migration")
if err != nil {
	t.Fatal(err)
}
mustExec(t, client, "python3", "-c", putFile, fs.FilesystemName, source.Path+"/ledger", "v2")

clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "orders-restored"})
if err != nil {
	t.Fatal(err) // a non-nil clone returned with an error is for inspection only
}
restored, err := clone.Wait(ctx)
if err != nil {
	status, _ := clone.Status(ctx)
	t.Fatalf("clone: %v (status %+v)", err, status)
}
// Hand restored.Path to the SUT, then check what it reads.
if got := mustExec(t, client, "python3", "-c", getFile, fs.FilesystemName, restored.Path+"/ledger"); got != "v1" {
	t.Fatalf("restored ledger holds %q", got)
}
```

Notes:

- `snapshot.Path` is the frozen data directory; a client can read the
  snapshot there without a clone.
- `Clone.Wait` waits within the cluster startup timeout or the caller's
  earlier deadline; a timeout leaves cloning running. A failed or canceled
  clone returns promptly and keeps its partial data until
  `Clone.RemovePartial`.
- `Clone.Watch` reports native state and progress while the clone runs, so a
  test can `Cancel` it or inject a fault mid-copy. Stopping the watch never
  cancels the clone.
- Ceph copies the snapshot's quota and layout. `CloneConfig.DataPool` selects
  another data pool and then clears the inherited RADOS namespace.

## Take a consistent snapshot of several subvolumes

Snapshots are taken one subvolume at a time and do not pause writers. To get one
checkpoint across several subvolumes, quiesce them, take the snapshots and
release.

```go
// fs as in "Mount a filesystem with libcephfs in a client container".
var members []*subvolume.Subvolume
for _, name := range []string{"orders", "payments"} {
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	members = append(members, volume)
}
// ... the SUT writes to both subvolumes ...

set, err := quiesce.Start(ctx, fs, members,
	quiesce.Config{Timeout: 20 * time.Second, Expiration: time.Minute})
if err != nil {
	// A non-nil set may exist after an uncertain creation; Ceph releases it
	// when Expiration passes.
	t.Fatal(err)
}
for _, volume := range members {
	if _, err := volume.CreateSnapshot(ctx, "checkpoint-1"); err != nil {
		t.Fatal(err) // Expiration resumes I/O even if the test stops here.
	}
}
if err := set.Release(ctx); err != nil {
	// The set expired, timed out or was changed: the snapshots are not a
	// consistent checkpoint.
	t.Fatal(err)
}
```

Notes:

- `quiesce.Start` returns once every member is `QUIESCED`, within `Timeout`.
  Choose `Expiration` longer than the snapshot step. While the set is
  `QUIESCED`, client I/O on the members is paused.
- `set.Status(ctx)` shows the state without extending the expiration, and
  `set.Watch` reports when the set stops being `QUIESCED`. An event is a
  sample, not a lease: `Release` stays the consistency result.
- Members must be subvolumes that `subvolume.Create` created on `fs`. Native
  sets can overlap paths; releasing this set does not cancel another.

## Take scheduled snapshots

An application that lists, reads or prunes scheduled snapshots needs the MGR
`snap_schedule` module to take them while the SUT runs. `snapschedule.Add`
adds a schedule with its retention to one directory and returns a `Lease`.
The module is not enabled by default, and enabling it restarts the active MGR,
so the test waits until the module answers before adding the schedule.

```go
cluster, err := cephfs.Run(ctx, ceph.DefaultImage)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]
if _, err := override.SetMGRModule(ctx, cluster.Container, "snap_schedule", true); err != nil {
	t.Fatal(err)
}
// Schedules in minutes need this module option.
if _, err := override.SetConfig(ctx, cluster.Container, ceph.ConfigSetting{
	Section: "mgr", Name: "mgr/snap_schedule/allow_m_granularity", Value: "true",
}); err != nil {
	t.Fatal(err)
}
observer, err := ceph.Observe(cluster.Container)
if err != nil {
	t.Fatal(err)
}
readyCtx, cancel := context.WithTimeout(ctx, 15*time.Minute)
defer cancel()
for {
	status, err := observer.ManagerStatus(readyCtx)
	if err == nil && status.Available {
		_, err = cluster.Ceph(readyCtx, "fs", "snap-schedule", "list", "/", "--fs", fs.FilesystemName, "--format", "json")
		if err == nil {
			break
		}
	}
	select {
	case <-readyCtx.Done():
		t.Fatalf("snap_schedule readiness: %v (last error %v)", readyCtx.Err(), err)
	case <-time.After(time.Second):
	}
}

lease, err := snapschedule.Add(ctx, fs, snapschedule.Config{
	Path: "/", Repeat: "1m", Retention: map[string]int{"n": 3},
})
if lease != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := lease.Restore(ctx); err != nil {
			t.Error(err)
		}
	})
}
if err != nil {
	t.Fatal(err)
}

// ... the SUT runs against the filesystem ...
watch, err := lease.Watch(ctx, ceph.WatchConfig{Interval: 10 * time.Second})
if err != nil {
	t.Fatal(err)
}
defer watch.Stop() // before Restore
pruned := false
for event := range watch.Events() {
	if event.Kind == ceph.WatchGap {
		continue
	}
	if event.Status.Pruned >= 1 {
		pruned = true
		break
	}
}
if !pruned {
	t.Fatalf("watch ended before the module pruned a snapshot: %v", watch.Stop())
}
snapshots, err := lease.Snapshots(ctx) // "scheduled-..." names, oldest first
if err != nil {
	t.Fatal(err)
}
t.Logf("scheduled snapshots: %v", snapshots)
```

Notes:

- `Lease.Watch` reports aggregate progress (active state, created and pruned
  counts, first and last snapshot times, retention), only on change. Two runs
  between reads are one event, and nothing says why the module deactivated a
  schedule. List the snapshots themselves with `Lease.Snapshots`.
- `Lease.Restore` removes the retention rules and the schedule the lease
  added; the snapshots stay. Keep a non-nil lease returned with an error and
  restore it, because the schedule may have been added before a reply was
  lost.
- `Add` refuses a disabled module, a directory that already has a schedule
  and a second lease of the same directory. The module keeps retention per
  directory, and rules a new schedule would inherit are refused.
- `Lease.Snapshots` runs libcephfs in the client container, which needs the
  Python `cephfs` binding.

## Fail over an MDS and replace a stopped MDS

With one active and one standby daemon, stopping the active daemon makes the
standby take rank 0. The test then either restarts the old daemon or retires it
and creates a new one. `cephfs/expect` states the takeover: rank 0 is up:active
on an owned daemon whose GID differs from the stopped one.

```go
cluster, err := cephfs.Run(ctx, ceph.DefaultImage,
	cephfs.WithFilesystems(cephfs.Config{ActiveMDS: 1, StandbyMDS: 1}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]

baseline, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
holder := baseline.Active[0]
var stopped *cephfs.MDS
for _, mds := range fs.MDSs() {
	if mds.ID == holder.Name {
		stopped = mds
	}
}
timeout := 10 * time.Second
if err := stopped.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
// Fail the old GID now instead of waiting for mds_beacon_grace.
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(holder.GID, 10)); err != nil {
	t.Fatal(err)
}
want := expect.MDSs{
	FilesystemID: baseline.FilesystemID,
	Ranks:        []expect.MDSRank{{Rank: 0, NotGID: holder.GID}},
	Owned:        true,
	Exact:        true,
}
var last expect.MDSEvaluation
for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
	status, err := fs.MDSStatus(ctx)
	if err == nil {
		last, err = want.Evaluate(*status)
	}
	if err == nil && last.Matched {
		break
	}
	if time.Now().After(deadline) {
		t.Fatalf("no takeover: %v (last error %v)", last, err)
	}
}
// Clients can mount again. WaitReady would fail now: standby capacity is missing.

// Option 1: restart the old daemon; it rejoins as a standby with a new GID.
//     err = stopped.Start(ctx)
// Option 2: retire it and let ScaleMDS start a daemon with a new name.
if err := stopped.RemoveStopped(ctx); err != nil {
	t.Fatal(err)
}
if err := fs.ScaleMDS(ctx, 1, 1); err != nil {
	t.Fatal(err)
}
if err := fs.WaitReady(ctx); err != nil {
	t.Fatal(err)
}
```

Notes:

- A match proves only what that one FSMap reported. A rank still in replay,
  reconnect or rejoin is not up:active and fails as `inactive`; up:active does
  not prove that clients reconnected. Mount a new client to check.
- To assert the restarted daemon as well, add
  `Standby: &expect.MDSStandbys{Count: 1, Daemons: []expect.MDSDaemon{{Name: holder.Name, NotGID: holder.GID}}}`.
- To react to the topology while the SUT runs, `fs.WatchMDSs` sends each
  change of `MDSStatus` on a channel. Receive its baseline before you stop the
  daemon. Its event `Status` can be evaluated with the same expectation.
- With `StandbyReplay: true` the follower takes over faster because it already
  replays the active daemon's journal; a restarted daemon rejoins as the new
  follower.

When the filesystem has a single MDS and no standby, nothing can take over. The
filesystem is unavailable: Ceph reports `FS_WITH_FAILED_MDS` and `FS_DEGRADED`
(warning) and `MDS_ALL_DOWN` (error), and new mounts fail after
`client_mount_timeout` with errno 110. `MDS.AddReplacement` starts a new daemon
for the failed rank:

```go
fs := cephfs.Filesystems(cluster.Container)[0] // 1 active, 0 standby
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
old := fs.MDSs()[0]
timeout := 10 * time.Second
if err := old.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
// Without a standby Ceph may keep a dead daemon registered as laggy.
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(status.Active[0].GID, 10)); err != nil {
	t.Fatal(err)
}
replacement, err := old.AddReplacement(ctx)
if err != nil {
	t.Fatal(err) // a non-nil replacement stays owned by the cluster
}
if err := old.RemoveStopped(ctx); err != nil {
	t.Fatal(err)
}
if err := fs.WaitReady(ctx); err != nil {
	t.Fatal(err)
}
t.Logf("rank 0 is now mds.%s", replacement.ID)
```

The old daemon's Cephx key stays in the cluster. Files written before the
failure are readable through the new daemon. `AddReplacement` is for a
filesystem with one active rank and no standby.

Instead of a replacement, the same container can be started again with
`old.Start(ctx)` after `mds fail`. The restarted daemon takes rank 0 with a
new GID, and a client that stayed mounted reconnects: its session keeps the
same client ID, PID and address, and a file it opened before the failure keeps
working. See [MDS sessions](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/messenger-client-fixtures.md#mds-sessions).

## Make the MDS read-only

A metadata server that hits a metadata-pool write error goes read-only: it
keeps its rank and answers reads, and refuses metadata mutations with `EROFS`
(errno 30). `MDS.ForceReadOnly` puts one owned daemon in that state without
touching a pool, so the test can check how the SUT reports read-only storage
and whether it recovers once another process takes the rank.

```go
const readOnlyProbe = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
path, payload = '/kept', b'kept bytes'
if sys.argv[2] == 'seed':
    fd = fs.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    fs.write(fd, payload, 0)
    fs.fsync(fd, False)
    fs.close(fd)
fd = fs.open(path, os.O_RDONLY)
assert fs.read(fd, 0, len(payload)) == payload
fs.close(fd)
result = 'writable'
try:
    fd = fs.open(path, os.O_WRONLY)
    fs.write(fd, payload, 0)
    fs.fsync(fd, False)
    fs.close(fd)
except cephfs.Error as e:
    result = 'errno %d' % abs(e.args[0])
fs.shutdown()
print(result)
`

cluster, err := cephfs.Run(ctx, ceph.DefaultImage,
	cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1}))
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
fs := cephfs.Filesystems(cluster.Container)[0]
client := startClient(t, cluster)
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "seed"); out != "writable" {
	t.Fatalf("before the fault: %s", out)
}
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
holder := status.Active[0]
var active *cephfs.MDS
for _, mds := range fs.MDSs() {
	if mds.ID == holder.Name {
		active = mds
	}
}
readOnly, err := active.ForceReadOnly(ctx)
if err != nil {
	t.Fatal(err) // the command may have reached the daemon
}
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "readonly"); out != "errno 30" {
	t.Fatalf("write on a read-only MDS: %s", out)
}

// There is no inverse command: only a new process ends the fault.
timeout := 10 * time.Second
if err := active.Stop(ctx, &timeout); err != nil {
	t.Fatal(err)
}
if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(holder.GID, 10)); err != nil {
	t.Fatal(err)
}
replacement, err := readOnly.WaitReplaced(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("rank 0 moved from GID %d to mds.%s (GID %d)", holder.GID, replacement.Name, replacement.GID)
if out := mustExec(t, client, "python3", "-c", readOnlyProbe, fs.FilesystemName, "recovered"); out != "writable" {
	t.Fatalf("write after the replacement: %s", out)
}
```

Notes:

- The daemon must hold the only active rank of its filesystem as up:active.
  A standby, a filesystem with more ranks and a daemon that already reports
  `MDS_READ_ONLY` are refused before any change. The call returns once the MON
  health reports that daemon read-only.
- `MDSReadOnlyFault` has no `Restore`. Restarting the container with
  `active.Start` also ends the fault, under a new GID. `WaitReplaced` confirms
  that another owned GID holds the rank; it never replaces the process itself.
- The fault reproduces the result of a metadata-pool failure, not the failure:
  no pool or OSD is touched. A client that held write capabilities or buffered
  data before the fault is not covered; mount a new client for each phase.

## Limit the file size (EFBIG)

`fs.OverrideMaxFileSize` lowers the filesystem's `max_file_size`, so a write
or truncate that would make a file larger than the limit fails with `EFBIG`
(errno 27) while smaller files stay usable. The limit is filesystem-wide: it
is not a quota, does not count used capacity and does not shrink existing
files.

```go
const sizeProbe = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open(sys.argv[2], os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
try:
    fs.write(fd, b'x' * int(sys.argv[3]), 0)
    print('written')
except cephfs.Error as e:
    print('errno', abs(e.args[0]))
finally:
    fs.close(fd)
    fs.shutdown()
`

// fs and client as in "Mount a filesystem with libcephfs in a client container".
limit, err := fs.OverrideMaxFileSize(ctx, cephfs.MinMaxFileSize) // 64 KiB, the native minimum
if limit != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = limit.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}
// Each probe is a new process, so it mounts with the MDSMap that holds the limit.
big := strconv.Itoa(cephfs.MinMaxFileSize + 1)
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/small", "4096"); out != "written" {
	t.Fatalf("4 KiB write under the limit: %s", out)
}
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/big", big); out != "errno 27" {
	t.Fatalf("write past the limit: %s", out)
}
if err := limit.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", sizeProbe, fs.FilesystemName, "/big", big); out != "written" {
	t.Fatalf("write after restore: %s", out)
}
```

Notes:

- Clients check the limit from the MDSMap they hold, so mount the client under
  test after the call returns.
- One override per filesystem may be active. `Restore` refuses a value that is
  neither the applied nor the captured one, and a filesystem recreated under
  the same name. Keep a non-nil handle returned with an error, since a lost
  reply can leave the value changed.

## Evict a frozen client

A client that stops responding keeps its session and capabilities until the MDS
gives up on it. Freezing the client container with `fault.Pause` reproduces
this. With limits shortened by `session.OverrideTimeouts`, the test can observe
the eviction, the blocklist entry and the loss of unsynced data.

```go
// The holder writes "durable" and syncs it, then caches "-volatile" without
// syncing, publishes its client ID and waits.
const holderScript = `import cephfs, os, sys, time
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open('/held', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
fs.write(fd, b'durable', 0)
fs.fsync(fd, 0)
fs.write(fd, b'-volatile', 7)
with open('/tmp/holder-id', 'w') as out:
    out.write(str(fs.get_instance_id()))
time.sleep(3600)
`
const readerScript = `import cephfs, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=sys.argv[1].encode())
fd = fs.open('/held', os.O_RDONLY)
print(fs.read(fd, 0, 64).decode())
fs.close(fd)
fs.shutdown()
`

// cluster and fs as in "Mount a filesystem with libcephfs in a client container".
findSession := func(id string) *session.Session {
	sessions, err := session.List(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if strconv.FormatUint(s.ID, 10) == id {
			return &s
		}
	}
	return nil
}

change, err := session.OverrideTimeouts(ctx, fs, session.Limits{
	Timeout: 30 * time.Second, Autoclose: time.Minute,
})
if change != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = change.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}

held := startClient(t, cluster)
mustExec(t, held, "sh", "-c", `nohup python3 -c "$1" "$2" >/tmp/holder.log 2>&1 &`,
	"sh", holderScript, fs.FilesystemName)
var id string
for deadline := time.Now().Add(time.Minute); id == ""; time.Sleep(200 * time.Millisecond) {
	if time.Now().After(deadline) {
		t.Fatal(mustExec(t, held, "cat", "/tmp/holder.log"))
	}
	id = mustExec(t, held, "sh", "-c", "cat /tmp/holder-id 2>/dev/null || true")
}
target := findSession(id)
if target == nil {
	t.Fatal("holder has no session")
}

pause, err := fault.Pause(ctx, cluster.Container, held)
if pause != nil {
	t.Cleanup(func() { _ = pause.Resume(context.Background()) })
}
if err != nil {
	t.Fatal(err)
}

// The reader needs the frozen holder's capabilities, so the MDS evicts the
// holder as soon as Timeout passes. The reader gets only the synced bytes.
other := startClient(t, cluster)
if got := mustExec(t, other, "python3", "-c", readerScript, fs.FilesystemName); got != "durable" {
	t.Fatalf("reader got %q", got)
}
for deadline := time.Now().Add(2 * time.Minute); findSession(id) != nil; time.Sleep(2 * time.Second) {
	if time.Now().After(deadline) {
		t.Fatal("the MDS kept the frozen client's session")
	}
}
observer, err := ceph.Observe(cluster.Container)
if err != nil {
	t.Fatal(err)
}
entries, err := observer.BlocklistEntries(ctx)
if err != nil {
	t.Fatal(err)
}
if !slices.ContainsFunc(entries, func(e ceph.BlocklistEntry) bool { return e.Address == target.Address }) {
	t.Fatalf("%s is not blocklisted", target.Address)
}
if err := pause.Resume(ctx); err != nil {
	t.Fatal(err)
}
```

What to expect:

| Situation | Eviction |
| --- | --- |
| Another client wants the capabilities | After about `Timeout` (30 s here). The waiting client blocks until then. |
| Nobody wants them | After about `Autoclose` (60 s here). The session stays `open` meanwhile. |

After `Resume`, the holder's old session fails with `ESHUTDOWN` (errno 108); a
new mount from the same container gets a new client ID and works. The blocklist
entry expires by itself (one hour by default) and is not removed by `Restore`.
To test eviction without blocklisting, set `mds_session_blocklist_on_timeout`
to `false` with `override.SetConfig` (section `mds`).

Notes:

- Both limits are MDSMap settings of one filesystem, so `override.SetConfig`
  cannot change them. Each must be a whole number of seconds and at least
  30 seconds.
- `session.List` reports a client once per rank and includes the fixture's
  own short-lived libcephfs probes. Match your client by `Session.ID`;
  `Session.Address` has the form blocklist entries use.
- `session.Watch(ctx, fs, ceph.WatchConfig{}, id)` reports the selected
  sessions as they appear, change state or disappear. Receive its baseline
  before the pause. A removal means only that the MDS no longer lists the
  session; read the blocklist separately.

## Keep an MDS active while it drops client messages

Pausing or stopping an MDS stops its beacons, so the MON marks it failed and a
standby takes over. To test a client against an MDS that stays `up:active` but
does not answer, enable the
messenger option `ms_blackhole_client` on that daemon. The MDS keeps talking to
the MON, no failover happens, and new client sessions cannot open. See
[Fault injection](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/fault-injection.md) for the other messenger options.

```go
const mountProbe = `import cephfs, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '5')
try:
    fs.mount(filesystem_name=sys.argv[1].encode())
    print('mounted')
except cephfs.Error as e:
    print('failed', abs(e.args[0]))
finally:
    fs.shutdown()
`

// cluster, fs and client as in "Mount a filesystem with libcephfs in a client container".
status, err := fs.MDSStatus(ctx)
if err != nil {
	t.Fatal(err)
}
active := status.Active[0]
hold, err := override.SetConfig(ctx, cluster.Container, ceph.ConfigSetting{
	Section: "mds." + active.Name, Name: "ms_blackhole_client", Value: "true",
})
t.Cleanup(func() { _ = hold.Restore(context.Background()) })
if err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "failed 110" {
	t.Fatalf("mount against a silent MDS: %s", out)
}
after, err := fs.MDSStatus(ctx)
if err != nil || after.Active[0].Name != active.Name || after.Active[0].GID != active.GID {
	t.Fatalf("the MDS was replaced: %+v %v", after, err)
}
if err := hold.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "mounted" {
	t.Fatalf("mount after restore: %s", out)
}
```

Notes:

- Use a new client process for each phase. The effect on sessions that were
  already open is not covered by this recipe.
- Never set `ms_blackhole_client` on the MON, the MGR or the `client` section:
  the fixture's own CLI is a client, so `override.SetConfig` and `Restore` would
  hang.
- `ms_inject_delay_type`, `ms_inject_delay_probability` and
  `ms_inject_delay_max` add random delays instead of dropping messages.

## Refuse new client sessions

To test how the SUT handles an MDS that rejects new clients while existing ones
keep working, `session.OverrideRefusal` sets the filesystem's
`refuse_client_session` flag. A client that mounts afterwards fails with
`EPERM` (errno 1) and gets no session; a client mounted before keeps working.

```go
// fs and client as in "Mount a filesystem with libcephfs in a client container",
// mountProbe as in "Keep an MDS active while it drops client messages".
refusal, err := session.OverrideRefusal(ctx, fs)
if refusal != nil {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = refusal.Restore(ctx)
	})
}
if err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "failed 1" {
	t.Fatalf("mount while sessions are refused: %s", out)
}
if err := refusal.Restore(ctx); err != nil {
	t.Fatal(err)
}
if out := mustExec(t, client, "python3", "-c", mountProbe, fs.FilesystemName); out != "mounted" {
	t.Fatalf("mount after restore: %s", out)
}
```

Notes:

- While the flag is set, every new session is refused, including the fixture's
  own libcephfs probes (pin reads, clone checks, snapshot schedule listings)
  and sessions the MGR `volumes` module opens. Restore it before those
  operations.
- Do not restart, fail or replace an MDS during the refusal unless the test
  wants to lose its clients: an open session that must reconnect is refused
  like a new one, the MDS drops it and blocklists the client.
- On a filesystem that already refuses new sessions, `OverrideRefusal` returns
  an error and no handle.
- To refuse only clients that lack a client feature,
  `session.OverrideRequiredFeatures(ctx, fs, "metric_collect")` adds the
  feature to `required_client_features`: a client that does not advertise it
  fails to mount with `EPERM`, and an open session that lacks it is evicted.
  `Restore` removes only the features the handle added; an evicted session
  stays closed and its blocklist entry stays.

## References

- API reference: [pkg.go.dev](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go) or `go doc` on each package
- Repository: [README](https://github.com/JSYoo5B/ceph-testcontainers-go#readme)
  and [guides](https://github.com/JSYoo5B/ceph-testcontainers-go/tree/main/docs/guides)
- Package overviews: [cephfs](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/README.md),
  [subvolume](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/subvolume/README.md),
  [quiesce](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/quiesce/README.md),
  [session](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/session/README.md),
  [snapschedule](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/snapschedule/README.md),
  [expect](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/cephfs/expect/README.md)
- Purpose and scope: [API purpose and purpose tags](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/api-purpose.md)
