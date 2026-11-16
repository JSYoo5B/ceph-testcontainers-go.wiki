# RGW S3

`rgw.Run` starts a cluster with a gateway, or `rgw.Start` adds gateways to an
existing cluster after the test has stored the RGW options it needs. The SUT
gets the gateway's S3 endpoint and the credentials of a user the test created;
the test checks buckets, objects, quotas, usage or pending notifications
afterwards. Accounts are in `rgw/account`, placement targets in
`rgw/placement`, persistent notification queues in `rgw/notification`, and
verdicts on storage counters in `rgw/expect`. Multisite is on
[[RGW Multisite]].

Each scenario follows the same shape: the **goal** of the test, the
**fixture** it builds independently of the system under test (SUT), the
**hand-off** of connection details to the SUT, an optional **condition** step
that reproduces an operational situation, the **verification** of the
collaborator's state after the SUT ran, and **cleanup**.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `gateway`, `ms`). Every snippet on this page compiles against the
current API; replace the command-line writers with your own client in a real
test.

## Helpers

The scenarios share a few helpers:

```go
import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"
)

// startCluster starts a cluster without gateways, so that RGW options can be
// applied before a gateway starts.
func startCluster(t *testing.T, opts ...testcontainers.ContainerCustomizer) *ceph.Container {
	t.Helper()
	cluster, err := ceph.Run(t.Context(), ceph.DefaultImage, opts...)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

// applyConfig stores central configuration and restores it at the end of the
// test. Restoring is optional when the cluster is discarded anyway. The handle
// is never nil and stays tracked after a failed write, so the cleanup is
// registered before the error is checked.
func applyConfig(t *testing.T, cluster *ceph.Container, settings ...ceph.ConfigSetting) {
	t.Helper()
	for _, setting := range settings {
		change, err := override.SetConfig(t.Context(), cluster, setting)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := change.Restore(ctx); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func newS3Client(endpoint, region, accessKey, secretKey string) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		UsePathStyle: true,
	})
}

// userClient builds an S3 client with the key pair that the user's creation
// generated.
func userClient(t *testing.T, endpoint, region string, user *rgw.User) *s3.Client {
	t.Helper()
	accessKey, secretKey, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal(err)
	}
	return newS3Client(endpoint, region, accessKey, secretKey)
}

// eventually polls check until it returns true or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before the deadline")
		}
		time.Sleep(time.Second)
	}
}
```

RGW runs as `client.admin`, so options go into the `client.admin` section (or
`client`). Apply them before `rgw.Start`: gateways read them when they start.
An alternative for options that never change during a test is
`ceph.WithConfigFile` with a `[client.admin]` section.

## Test an S3 client with the AWS SDK for Go

The gateway's own test user (`gateway.AccessKey`, `gateway.SecretKey`) is
enough for a single principal. Create one user per principal when the test
checks permissions between users. A user's credentials are key handles:
`User.CreationKey` is the key pair its creation generated.

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}

clients := map[string]*s3.Client{}
for _, id := range []string{"owner", "reader"} {
	user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	clients[id] = userClient(t, endpoint, gateway.Region, user)
}
// clients["owner"] creates a bucket and a bucket policy;
// clients["reader"] checks access denied, then granted.
```

Notes:

- Always use path-style addressing. Virtual-hosted-style bucket names would
  need DNS for every bucket.
- Sign with `gateway.Region` (`Config.Region`, `us-east-1` by default).
- Versioning, multipart uploads, ACLs, bucket policies and object lock need no
  server preparation. Object lock must be enabled when the bucket is
  created (`ObjectLockEnabledForBucket: aws.Bool(true)`).
- Tenant users address buckets of their own tenant by plain name. Path-style
  requests reach a bucket in another tenant as `tenant:bucket`.
- Recent AWS SDK releases add CRC checksums to uploads by default. If a gateway
  rejects such requests, set `RequestChecksumCalculation:
  aws.RequestChecksumCalculationWhenRequired` and `ResponseChecksumValidation:
  aws.ResponseChecksumValidationWhenRequired` in `s3.Options`.
- Printing a gateway, user or key handle never writes keys. `Gateway.Admin`
  output can contain them; keep it out of test logs.
- Release-specific S3 behavior (conditional writes, SSE-C multipart
  completion, SigV4 headers and more) is listed in
  [Known release issues](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/known-release-issues.md#rgw).

## Run several gateways in one zone

Gateways of one cluster serve the same data. This tests client failover between
endpoints, or credentials shared by several gateways:

```go
cluster, err := rgw.Run(ctx, ceph.DefaultImage,
	rgw.WithGateways(
		rgw.Config{Name: "a"},
		rgw.Config{Name: "b", SkipUserCreation: true},
	),
)
testcontainers.CleanupContainer(t, cluster)
if err != nil {
	t.Fatal(err)
}
gateways, err := rgw.Gateways(ctx, cluster.Container)
if err != nil {
	t.Fatal(err)
}
// gateways is sorted: a, b
a, b := gateways[0], gateways[1]
// Write through a with a's test user, read through b with the same keys.

// Remove a; b keeps serving users, buckets and objects.
if err := a.Remove(ctx); err != nil {
	t.Fatal(err)
}
endpoint, err := b.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Read the objects written through a from endpoint with a's keys; b skipped
// user creation and has none of its own.
_ = newS3Client(endpoint, b.Region, a.AccessKey, a.SecretKey)
```

Users, accounts and placement handles belong to the cluster, not to one
gateway: their operations run through any running gateway of their scope, so
they keep working after the gateway that created them is removed.

The package has no load balancer. When the SUT must keep one URL while the
gateway behind it stops, the test runs its own TCP forwarder in front of two
gateways; see the
[stable endpoint recipe](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/README.md#stable-endpoint-across-gateways).

## Users and tenants

The same local ID and bucket names in two tenants stay isolated:

```go
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
alpha, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app", Tenant: "alpha"})
if err != nil {
	t.Fatal(err)
}
beta, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app", Tenant: "beta"})
if err != nil {
	t.Fatal(err)
}
if alpha.ID() != "alpha$app" || beta.ID() != "beta$app" {
	t.Fatalf("tenant IDs: %s, %s", alpha.ID(), beta.ID())
}
// Both users create a bucket "data"; each sees only its own.
```

- A tenant is letters, digits and underscores and must not look like an
  account ID.
- `CreateUser` refuses an existing ID and never changes its keys or policy.
  An empty ID generates a unique one.
- `UserConfig.AdminCaps` grants explicit Admin Ops capabilities (see
  [Usage logs and Admin Ops](#usage-logs-and-admin-ops)); the fixture never
  grants the global admin or the multisite system flag.
  `UserConfig.MaxBuckets` limits bucket creation (`0` is unlimited, `-1`
  forbids creating buckets).
- `User.Info` reads the native policy: quotas, capabilities, suspension,
  placement defaults and tags.

## Accounts and root users

An application that works with RGW accounts needs a fresh account, its quota
and root users whose buckets the account owns. `account.Create` creates the
account; a root user is an ordinary `*rgw.User` created with
`UserConfig.Account`. The SUT receives the root user's keys and runs IAM
operations itself.

```go
import (
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/account"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
)

gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
acct, err := account.Create(ctx, gateway, account.Config{Name: "team", Tenant: "team"})
if err != nil {
	t.Fatal(err)
}
// Account quota sizes must be -1, zero or a multiple of 1024.
if err := acct.SetQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: 1 << 20, MaxObjects: -1}); err != nil {
	t.Fatal(err)
}
rootA, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "root-a", DisplayName: "root-a", Account: acct})
if err != nil {
	t.Fatal(err)
}
rootB, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "root-b", DisplayName: "root-b", Account: acct})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Give the SUT endpoint, gateway.Region and rootA's keys.
_ = userClient(t, endpoint, gateway.Region, rootA)

// After the SUT wrote two objects of 1024 bytes: the usage of either root
// user is the account aggregate, so rootB reports rootA's objects.
want := expect.UserUsage{
	UserID: rootB.ID(), Scope: expect.UsageScopeAccount, OwnerID: acct.ID(),
	Objects: 2, SizeBytes: 2048,
}
var last expect.UserUsageEvaluation
eventually(t, time.Minute, func() bool {
	usage, err := rootB.Usage(ctx)
	if err != nil {
		t.Fatal(err) // a failed query is never a mismatch
	}
	last, err = want.Evaluate(usage)
	if err != nil {
		t.Fatal(err) // an invalid expectation or a malformed observation
	}
	return last.Matched
})
t.Log(last) // names each identity or counter that differs
```

Notes:

- The account's tenant is inherited by its root users when
  `UserConfig.Tenant` is empty; a different tenant is refused, and
  `DisplayName` must be a valid IAM user name.
- Account-owned storage is limited on the account: `Account.SetQuota` for the
  aggregate and `Account.SetBucketQuota` for each bucket. `User.SetQuota`
  refuses a root user. Enforcement goes through caches and asynchronous
  accounting, so poll with new writes.
- `Account.Info` reads the account's native limits and quotas.
- The account handle records the native lifetime of the account it created:
  an account deleted and created again with the same ID is refused.
- `expect.UserUsage.Evaluate` reads only its arguments. It compares the user,
  tenant (when set), scope, owner, object count and logical size; polling
  stays with the test. A match proves only what that one stats read reported,
  not object content or quota enforcement.
- Clean up by terminating the cluster. `User.Remove` and `Account.Remove` are
  for tests of those steps: account buckets belong to the account and may
  outlive a root user, and `Account.Remove` refuses an account that still has
  users, buckets, roles, groups, OIDC providers or topics.

## Rotate S3 credentials

A test of how the SUT picks up a new key pair, and stops using the old one,
adds a key to the same user and revokes the old one. The user and its data
stay.

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
if err != nil {
	t.Fatal(err)
}
oldKey := user.CreationKey()
// Hand the SUT oldKey.Credentials(); it writes its objects.

newKey, err := user.CreateS3Key(ctx)
if err != nil {
	t.Fatal(err)
}
newAccess, newSecret, err := newKey.Credentials()
if err != nil {
	t.Fatal(err)
}
// Give the SUT newAccess and newSecret the way it reads its configuration.
_, _ = newAccess, newSecret

if err := oldKey.Revoke(ctx); err != nil {
	t.Fatal(err)
}
// Poll with new requests: once the gateways' metadata caches see the removal,
// requests signed with the old key fail with 403 and the SUT's requests with
// the new key succeed.
```

- A key handle names one key pair for good. Its `Credentials` keep returning
  the same keys after `Revoke`, so a test can hand a revoked key to the SUT
  and check that RGW refuses it.
- `Revoke` is irreversible. The last active fixture-created key of a user
  cannot be revoked; create its replacement first.
- Creating or revoking a key changes what RGW accepts, not what the SUT uses.
  Assert with requests the SUT makes afterwards.
- A failed `CreateS3Key` is never retried. A returned key whose outcome is
  unknown is only revocable, and its `Revoke` settles and removes it.

## Make lifecycle tests fast

Lifecycle rules count in days. `rgw_lc_debug_interval` makes one lifecycle day
last the given number of seconds. Disabling the background lifecycle threads
and processing the bucket explicitly makes the test deterministic:

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_lc_debug_interval", Value: "2"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_enable_lc_threads", Value: "false"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

// Create bucket "logs", a rule expiring "tmp/" after 1 day, and objects
// "tmp/a" and "keep/b" with the S3 client.

time.Sleep(3 * time.Second) // more than one lifecycle "day"
if _, err := gateway.Admin(ctx, "lc", "process", "--bucket", "logs"); err != nil {
	t.Fatal(err)
}
eventually(t, 30*time.Second, func() bool {
	_, err := client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String("logs"), Key: aws.String("tmp/a"),
	})
	return err != nil // NotFound once expired
})
// "keep/b" must still be readable.
```

With the background threads left enabled, the gateway processes lifecycle on
its own schedule and the timing is less predictable. This tests the S3 contract
with an accelerated clock, not real day boundaries. `Gateway.Admin` is bounded
by `ctx` alone, so give a slow maintenance command a deadline that fits it.

## Bucket notifications to an HTTP endpoint

RGW pushes bucket notifications to the endpoint of an SNS-compatible topic. The
test needs a gateway, a user and an HTTP receiver that the gateway can reach.
Run the receiver in a container attached to the cluster:

```go
const receiverScript = `import http.server, json, sys
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        with open("/tmp/events.log", "a") as log:
            for record in json.loads(body).get("Records", []):
                log.write(record["eventName"] + " " + record["s3"]["object"]["key"] + "\n")
        self.send_response(200)
        self.end_headers()
http.server.HTTPServer(("0.0.0.0", int(sys.argv[1])), Handler).serve_forever()
`

cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "notifier"})
if err != nil {
	t.Fatal(err)
}
accessKey, secretKey, err := user.CreationKey().Credentials()
if err != nil {
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}

// The default image has Python. WithIdleEntrypoint runs under Docker's init,
// which reaps background processes started with Exec.
receiver, err := testcontainers.Run(ctx, ceph.DefaultImage,
	cluster.WithClient(), ceph.WithIdleEntrypoint())
testcontainers.CleanupContainer(t, receiver)
if err != nil {
	t.Fatal(err)
}
if err := receiver.CopyToContainer(ctx, []byte(receiverScript), "/tmp/receiver.py", 0o644); err != nil {
	t.Fatal(err)
}
if _, _, err := receiver.Exec(ctx, []string{"sh", "-c",
	"nohup python3 /tmp/receiver.py 8080 >/tmp/receiver.out 2>&1 &"}); err != nil {
	t.Fatal(err)
}

// The address the gateway uses to reach the receiver.
facts, err := ceph.FactsOf(cluster)
if err != nil {
	t.Fatal(err)
}
host := facts.PublicAddress // host mode
if !facts.UsesHostNetwork {
	if host, err = receiver.ContainerIP(ctx); err != nil {
		t.Fatal(err)
	}
}
pushEndpoint := "http://" + net.JoinHostPort(host, "8080")

topics := sns.New(sns.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
})
topic, err := topics.CreateTopic(ctx, &sns.CreateTopicInput{
	Name:       aws.String("uploads"),
	Attributes: map[string]string{"push-endpoint": pushEndpoint},
})
if err != nil {
	t.Fatal(err)
}

client := newS3Client(endpoint, gateway.Region, accessKey, secretKey)
// Create bucket "inbox", then:
if _, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
	Bucket: aws.String("inbox"),
	NotificationConfiguration: &types.NotificationConfiguration{
		TopicConfigurations: []types.TopicConfiguration{{
			Id:       aws.String("incoming"),
			TopicArn: topic.TopicArn,
			Events:   []types.Event{"s3:ObjectCreated:*", "s3:ObjectRemoved:*"},
			Filter: &types.NotificationConfigurationFilter{Key: &types.S3KeyFilter{
				FilterRules: []types.FilterRule{{
					Name: types.FilterRuleNamePrefix, Value: aws.String("in/"),
				}},
			}},
		}},
	},
}); err != nil {
	t.Fatal(err)
}
// Write "in/a" and "out/b", delete "in/a", then poll /tmp/events.log with
// receiver.Exec until it contains "ObjectCreated:Put in/a" and
// "ObjectRemoved:Delete in/a". "out/b" is outside the filter.
```

Notes:

- The topic ARN has the form `arn:aws:sns:<zonegroup>::<name>`.
- In host mode the receiver binds a port on the Docker host; choose a free one.
- The topic API is a form-encoded `POST /` on the gateway endpoint. Any
  SigV4-signed client works; the SNS client of the AWS SDK is the simplest.
- The topic and its notification rules belong to the SUT and the test. Remove
  notification rules with the RGW extension `DELETE /<bucket>?notification`
  and topics with SNS `DeleteTopic` if the test reuses the bucket.

See the Ceph [bucket notifications](https://docs.ceph.com/en/tentacle/radosgw/notifications/)
documentation for event types and topic attributes.

## Pending notifications in a persistent queue

With the topic attributes `persistent=true` and, optionally,
`retry_sleep_duration=<seconds>`, RGW queues events and delivers them
asynchronously: S3 writes do not wait for the receiver, and events written
while the receiver is down stay pending inside RGW. `notification.Queue`
reads that queue, so a test of a consumer can tell an event still pending in
RGW from one the consumer lost:

```go
import "github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"

// The SUT created the persistent topic "orders" and a notification rule on
// its bucket; the consumer is down.
topic := notification.Topic{Name: "orders"}
pending := func(s notification.QueueSnapshot) bool {
	return s.Stats.Entries > 0 && slices.ContainsFunc(s.Pending, func(e notification.PendingEntry) bool {
		return e.Key == "orders/42" && e.EventName == "ObjectCreated:Put"
	})
}
// After the SUT's write the event becomes pending, but not necessarily
// before the first read.
eventually(t, 2*time.Minute, func() bool {
	snapshot, err := notification.Queue(ctx, gateway, topic, notification.Sample{MaxEntries: 10})
	if err != nil {
		t.Fatal(err) // check the error before reading zero entries as empty
	}
	return pending(snapshot)
})
// Start the consumer, wait until it reports orders/42, then poll Queue until
// the entry has left the queue.
```

- A snapshot is point-in-time RGW evidence, not a delivery verdict. An empty
  queue does not prove that the consumer received anything, and a queue can
  shrink because entries expired or ran out of retries
  (`Metadata.TimeToLive`, `MaxRetries`). The consumer's own record decides
  end-to-end delivery.
- The zero `Sample` reads only the statistics. A sample holds at most
  `MaxSampleEntries` entries; one that does not fit in `MaxBytes` is refused,
  not shortened.
- A topic without a persistent queue returns `notification.ErrNotPersistent`,
  a missing topic matches `fs.ErrNotExist`, and a cluster before Ceph 19
  matches `ceph.ErrUnsupported`.
- `PendingEntry` keeps the event, configuration, bucket, key and version
  identity. Push endpoints and their arguments, user identities and object
  metadata are never returned.
- `Queue` only reads: it never changes or removes the topic, which stays the
  SUT's. Account-owned topics are not selected by a tenant; read them with
  `Gateway.Admin`.

## STS AssumeRole

STS issues temporary credentials for roles. Every gateway that should accept
the session tokens needs the same `rgw_sts_key`, so set it before starting the
gateways. `Gateway.CreateRole` creates the role with its trust policy and
inline permission policies and hands off its ARN; AssumeRole and the use of
the temporary credentials belong to the SUT.

```go
import tcexec "github.com/testcontainers/testcontainers-go/exec"

cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))

// Generate a session-token key. Never log it.
control, err := cluster.ControlContainer(ctx)
if err != nil {
	t.Fatal(err)
}
_, out, err := control.Exec(ctx,
	[]string{"ceph-authtool", "--gen-print-key"}, tcexec.Multiplexed())
if err != nil {
	t.Fatal(err)
}
key, err := io.ReadAll(out)
if err != nil {
	t.Fatal(err)
}
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_sts_key", Value: strings.TrimSpace(string(key))},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_s3_auth_use_sts", Value: "true"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
owner, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "owner"})
if err != nil {
	t.Fatal(err)
}
assumer, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "assumer"})
if err != nil {
	t.Fatal(err)
}

// Policy documents are single-line JSON strings.
trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["arn:aws:iam:::user/assumer"]},"Action":["sts:AssumeRole"]}]}`
permission := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::shared/*"}]}`
role, err := gateway.CreateRole(ctx, rgw.RoleConfig{
	Name: "reader", Path: "/app/", TrustPolicy: trust,
	Policies: []rgw.RolePolicy{{Name: "read-shared", Document: permission}},
})
if err != nil {
	t.Fatal(err)
}
roleARN, err := role.ARN()
if err != nil {
	t.Fatal(err)
}

// Hand the SUT endpoint, assumer's keys and roleARN. A test client playing
// the SUT:
endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
accessKey, secretKey, err := assumer.CreationKey().Credentials()
if err != nil {
	t.Fatal(err)
}
stsClient := sts.New(sts.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
})
assumed, err := stsClient.AssumeRole(ctx, &sts.AssumeRoleInput{
	RoleArn:         aws.String(roleARN),
	RoleSessionName: aws.String("test"),
})
if err != nil {
	t.Fatal(err)
}
c := assumed.Credentials
temporary := s3.New(s3.Options{
	BaseEndpoint: aws.String(endpoint),
	Region:       gateway.Region,
	Credentials: credentials.NewStaticCredentialsProvider(
		*c.AccessKeyId, *c.SecretAccessKey, *c.SessionToken),
	UsePathStyle: true,
})
// owner creates bucket "shared" and its objects beforehand; temporary can
// read shared/*, while writes and other keys are denied.
_, _ = owner, temporary
```

Notes:

- Without `rgw_sts_key` and `rgw_s3_auth_use_sts=true` the role exists but
  AssumeRole fails.
- The role is created in the empty tenant, outside any account. An existing
  role of the same name is refused, never adopted. An empty `Name` generates
  a unique one (`Role.Name`).
- RGW re-reads the role on each S3 request made with a session token, so a
  change to the role's permission policy (for example an explicit deny with
  `gateway.Admin(ctx, "role-policy", "put", ...)`) applies to existing
  sessions. A trust policy change controls new `AssumeRole` calls; do not rely
  on it to revoke tokens already issued. Policy edits reach RGW through
  metadata caches, so poll with new requests.
- `Role.Remove` deletes only what the fixture created. It refuses a role whose
  trust policy, tags or metadata changed, or that holds a policy the fixture
  did not put, until the role is back as the fixture created it. Removing a
  role does not revoke temporary credentials in RGW's caches at once.
  `Role.ARN` stays the same after `Remove`, so the test can hand a removed
  role to the SUT and check that STS refuses it.
- If you sign STS requests yourself, sign `Content-Type` and
  `x-amz-content-sha256` when the client sends them. Tentacle 20.2.4 refuses
  a request that sends them unsigned with 403 `AccessDenied`.
- Read a known role with `role get --role-name <name>`; a missing role exits
  with status 2. Do not use `role list` with more than 100 roles: on Tentacle
  20.2.4 it never ends.
- The principal of a tenant user is `arn:aws:iam::<tenant>:user/<id>`.
- OIDC/WebIdentity, Keycloak, LDAP and Keystone need separate identity
  providers and are not covered here.

See the Ceph [STS](https://docs.ceph.com/en/tentacle/radosgw/STS/) and
[role](https://docs.ceph.com/en/tentacle/radosgw/role/) documentation.

## Swift and S3 on the same gateway

The Swift API is served under `/swift` next to S3. With
`rgw_swift_account_in_url=true`, storage URLs include the account
(`/swift/v1/AUTH_<uid>`):

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_swift_account_in_url", Value: "true"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "app"})
if err != nil {
	t.Fatal(err)
}

// A Swift subuser with its own key.
const swiftKey = "swift-test-secret"
swiftUser := user.ID() + ":swift"
if _, err := gateway.Admin(ctx, "subuser", "create", "--uid", user.ID(),
	"--subuser", swiftUser, "--access", "full",
	"--key-type", "swift", "--secret", swiftKey); err != nil {
	t.Fatal(err)
}

endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/auth", nil)
req.Header.Set("X-Auth-User", swiftUser)
req.Header.Set("X-Auth-Key", swiftKey)
resp, err := http.DefaultClient.Do(req)
if err != nil {
	t.Fatal(err)
}
resp.Body.Close()
token := resp.Header.Get("X-Auth-Token")
storage, err := url.Parse(resp.Header.Get("X-Storage-Url"))
if err != nil {
	t.Fatal(err)
}
// Use endpoint + storage.Path for container and object requests with the
// X-Auth-Token header. The host in X-Storage-Url may be an internal address.
list, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+storage.Path, nil)
if err != nil {
	t.Fatal(err)
}
list.Header.Set("X-Auth-Token", token)
listed, err := http.DefaultClient.Do(list)
if err != nil {
	t.Fatal(err)
}
listed.Body.Close() // 200 or 204 with the account's containers
```

Objects written through Swift are readable through S3 with the user's S3 keys,
and the other way round. `subuser rm --subuser <uid>:swift --purge-keys`
revokes the Swift key; tokens issued earlier stop working.

Ceph's default `rgw_enable_apis` already includes the S3, Swift, STS, IAM and
admin APIs. If you set the option, list every API the test uses (for example
`s3,swift,swift_auth,sts,iam,admin,notifications`). Moving Swift to the root
prefix (`rgw_swift_url_prefix=/`) cannot be combined with S3 on the same
gateway. Swift large objects, temporary URLs and Keystone catalogues are out
of scope.

## Server-side encryption with Vault

SSE-KMS needs an external key management service. HashiCorp Vault's KV v2
engine works with the
[Testcontainers Vault module](https://golang.testcontainers.org/modules/vault/).
Vault is a test service of its own; it is not part of the Ceph images, and
the package has no KMS type. The test owns Vault, its keys, policies and
tokens, and wires RGW to it with `override.SetConfig` and
`testcontainers.WithFiles` on `rgw.Start`.

Order: start the cluster, start Vault where the gateway can reach it, prepare
the key and a token, apply the RGW options, start the gateway with the token
file.

1. Start Vault with `vault.Run(ctx, "hashicorp/vault:1.21.4", vault.WithToken(rootToken), ...)`.
   In bridge mode attach it to the cluster network: read
   `facts, err := ceph.FactsOf(cluster)` and pass
   `network.WithNetworkName(nil, facts.NetworkName)`. In host mode keep it
   on a Docker bridge (`network.WithBridgeNetwork()`); the host-network gateway
   reaches the container IP on the same Docker host. Register
   `testcontainers.CleanupContainer` for it.
2. Through the Vault HTTP API (`HttpHostAddress`) with the root token: mount a
   KV v2 engine at `tc`, store a base64-encoded 256-bit key at
   `tc/data/<key-id>` as `{"data":{"key":"<base64>"}}`, write a policy that
   only reads that path, and create a token with that policy. Do not give the
   root token to RGW.
3. Apply the RGW options and start the gateway with the token file:

```go
// vaultContainer is the Vault container from step 1, scopedToken the token
// from step 2.
vaultIP, err := vaultContainer.ContainerIP(ctx)
if err != nil {
	t.Fatal(err)
}
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_s3_kms_backend", Value: "vault"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_auth", Value: "token"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_token_file", Value: "/tc/vault-token"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_addr", Value: "http://" + net.JoinHostPort(vaultIP, "8200")},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_prefix", Value: "/v1/tc/data"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_vault_secret_engine", Value: "kv"},
	// Only because this recipe uses plain HTTP to the gateway.
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_crypt_require_ssl", Value: "false"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{},
	testcontainers.WithFiles(testcontainers.ContainerFile{
		Reader:            strings.NewReader(scopedToken),
		ContainerFilePath: "/tc/vault-token",
		FileMode:          0o600,
	}))
if err != nil {
	t.Fatal(err)
}

endpoint, err := gateway.S3Endpoint(ctx)
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

// Upload with SSE-KMS and the key ID stored in Vault (bucket "secure" exists).
payload := []byte("secret document")
if _, err := client.PutObject(ctx, &s3.PutObjectInput{
	Bucket:               aws.String("secure"),
	Key:                  aws.String("doc"),
	Body:                 bytes.NewReader(payload),
	ServerSideEncryption: types.ServerSideEncryptionAwsKms,
	SSEKMSKeyId:          aws.String("allowed"),
}); err != nil {
	t.Fatal(err)
}
```

What the recipe relies on:

- Every gateway runs as `client.admin`, so the options apply to every gateway
  of the cluster and are read when a gateway starts. Gateways differ only in
  the files at those paths: every gateway that serves encrypted objects needs
  its own copy of the token file.
- With `rgw_crypt_require_ssl` left at `true`, RGW refuses SSE requests over
  plain HTTP. For HTTPS on both legs (`Config.TLS` towards the SUT,
  `rgw_crypt_vault_verify_ssl` and `rgw_crypt_vault_ssl_cacert` towards
  Vault), and for SSE-S3 with a Transit engine, follow the
  [external KMS recipe](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/README.md#server-side-encryption-with-an-external-kms).
- RGW reads the token file on every Vault request, so a test replaces a token
  by writing the new one next to the file and renaming it over the same path
  (mode `0600`), without restarting the gateway.
- RGW keeps its connection to Vault open, so a cut KMS surfaces only when
  libcurl's low-speed limit aborts a request: lower `rgw_curl_low_speed_time`
  for a test that cuts the KMS.
- What RGW answers when the token is revoked or the KMS is cut, and how key
  deletion differs between releases, is recorded by the experiment case
  [`rgw_kms_failure_modes`](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/internal/integration/experiments/rgw_kms_failure_modes/README.md).

Production Vault features (HA, seal/unseal, agent token renewal) and other KMS
backends need their own setup. See Ceph's
[Vault integration](https://docs.ceph.com/en/tentacle/radosgw/vault/).

## Usage logs and Admin Ops

The usage log records dated request and byte counters per user and category.
It is disabled by default. Enable it before the gateway starts and shorten the
flush settings:

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
applyConfig(t, cluster,
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_enable_usage_log", Value: "true"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_usage_log_tick_interval", Value: "1"},
	ceph.ConfigSetting{Section: "client.admin", Name: "rgw_usage_log_flush_threshold", Value: "1"},
)
gateway, err := rgw.Start(ctx, cluster, rgw.Config{SkipUserCreation: true})
if err != nil {
	t.Fatal(err)
}
producer, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "producer"})
if err != nil {
	t.Fatal(err)
}
operator, err := gateway.CreateUser(ctx, rgw.UserConfig{
	ID: "operator", AdminCaps: "usage=read;ratelimit=read",
})
if err != nil {
	t.Fatal(err)
}
// producer generates S3 traffic; operator reads its usage below.
_, _ = producer, operator
```

Admin Ops requests are ordinary SigV4 requests (service name `s3`) signed with
the keys of a user that has the needed capability. A small helper with the AWS
SDK signer:

```go
import v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

func adminRequest(ctx context.Context, method, endpoint, pathAndQuery, region string, user *rgw.User) (*http.Response, error) {
	accessKey, secretKey, err := user.CreationKey().Credentials()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+pathAndQuery, nil)
	if err != nil {
		return nil, err
	}
	const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", emptyHash)
	creds := aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey}
	err = v4.NewSigner().SignHTTP(ctx, creds, req, emptyHash, "s3", region, time.Now(),
		func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}
```

Read the producer's usage after its S3 traffic. Persistence is asynchronous even
with the short flush settings, so poll (up to about 90 seconds):

```go
query := url.Values{
	"uid": {producer.ID()}, "show-entries": {"true"},
	"show-summary": {"true"}, "format": {"json"},
}
resp, err := adminRequest(ctx, http.MethodGet, endpoint, "/admin/usage?"+query.Encode(),
	gateway.Region, operator)
if err != nil {
	t.Fatal(err)
}
defer resp.Body.Close()
// Look for the put_obj and get_obj categories with successful operations and
// bytes received and sent.
```

| Request | Capability |
| --- | --- |
| `GET /admin/usage?uid=<uid>&show-entries=true&show-summary=true&format=json` | `usage=read` |
| `DELETE /admin/usage?uid=<uid>&remove-all=false&format=json` | `usage=write` |
| `GET /admin/ratelimit?ratelimit-scope=bucket&bucket=<name>&format=json` | `ratelimit=read` |
| `POST /admin/ratelimit?ratelimit-scope=bucket&bucket=<name>&...` | `ratelimit=write` |

A user without the capability gets 403 `AccessDenied`. Add capabilities later
with `gateway.Admin(ctx, "caps", "add", "--uid", operator.ID(), "--caps",
"usage=write;ratelimit=write")` and remove them with `caps rm`. Capabilities
grant an operation type, not access to particular users or buckets: scope each
request with `uid` or `bucket`. When trimming usage, always pass the `uid`;
never send `remove-all=true` or an unscoped trim, which clears the log of every
user.

The usage log is dated request accounting. Storage counters (objects and
bytes a user or account holds) come from `User.Usage` instead; see
[Accounts and root users](#accounts-and-root-users) for evaluating them with
`rgw/expect`. On Squid 19.2.5 and Tentacle 20.2.4 a browser form upload is
counted with `bytes_received` 0.

See the Ceph [Admin Ops API](https://docs.ceph.com/en/tentacle/radosgw/adminops/).

## Throttle the SUT with a rate limit

A rate limit makes RGW answer excess requests with HTTP 503 `SlowDown`, for a
test of the SUT's reaction to throttling. It is separate from quotas.
`User.OverrideRateLimit` applies a policy to the user itself or to one bucket
it owns, and the returned handle restores the prior policy:

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "throttled"})
if err != nil {
	t.Fatal(err)
}
// The user creates buckets "limited" and "open" with its S3 client.

limit, err := user.OverrideRateLimit(ctx,
	rgw.RateLimitScope{Bucket: "limited"},
	rgw.RateLimit{Enabled: true, MaxReadOps: 1}, // zero leaves a budget unlimited
)
// The handle is never nil; one returned with an error may hold an uncertain
// change, so register its Restore first.
t.Cleanup(func() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := limit.Restore(ctx); err != nil {
		t.Error(err)
	}
})
if err != nil {
	t.Fatal(err)
}
// Repeated GETs of an object in "limited" soon return 503 SlowDown; "open" is
// not affected. Poll: gateways learn the policy through metadata caches.
```

- Budgets count per minute: `MaxReadOps` and `MaxWriteOps` count requests,
  `MaxReadBytes` and `MaxWriteBytes` payload bytes. GET and HEAD count as
  reads, every other method as a write.
- Every gateway process counts its own budget, so two gateways serving the
  same bucket admit up to twice the budget. A policy is not a cluster-wide
  request budget.
- A bucket scope throttles every request to that bucket, whoever signs it.
  The zero `RateLimitScope` throttles every request the user signs; it needs
  Ceph 20 and returns `ceph.ErrUnsupported` on Squid, whose gateway never
  applies a user's policy.
- `Restore` puts the prior policy back. For a user that stored no policy it
  stores the native default (every budget zero, disabled), because
  `radosgw-admin` cannot delete a policy. It refuses a bucket that the SUT
  deleted and created again, and a policy edited outside the handle.
- A second override of the same scope is refused until the first is
  restored. Poll with new requests before relying on unthrottled access.

## Quotas, suspension and resharding

`User.SetQuota` sets the user's aggregate limits, `User.SetBucketQuota` the
limits of each bucket the user owns, and `User.Suspend` disables or
re-enables its S3 access. For each limit, `-1` disables it and zero is a real
zero limit:

```go
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "tenant-app"})
if err != nil {
	t.Fatal(err)
}
if err := user.SetQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: 10 << 20, MaxObjects: -1}); err != nil {
	t.Fatal(err)
}
if err := user.SetBucketQuota(ctx, rgw.Quota{Enabled: true, MaxSizeBytes: -1, MaxObjects: 100}); err != nil {
	t.Fatal(err)
}
info, err := user.Info(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("user quota %+v, bucket quota %+v", info.UserQuota, info.BucketQuota)
// The SUT writes past the limit and must handle 403 QuotaExceeded. Poll with
// new writes: enforcement goes through native statistics and caches.

if err := user.Suspend(ctx, true); err != nil {
	t.Fatal(err)
}
// Requests signed by the user soon fail with 403; Suspend(ctx, false)
// re-enables it.
```

To limit one named bucket, and to reshard a bucket on demand, use `Admin`:

```go
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
// Stop the background resharder from racing the explicit reshard below.
applyConfig(t, cluster, ceph.ConfigSetting{
	Section: "client.admin", Name: "rgw_dynamic_resharding", Value: "false",
})
gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}

// After creating "limited" and "sibling" with the S3 client:
for _, args := range [][]string{
	{"quota", "set", "--quota-scope", "bucket", "--bucket", "limited", "--max-objects", "2"},
	{"quota", "enable", "--quota-scope", "bucket", "--bucket", "limited"},
} {
	if _, err := gateway.Admin(ctx, args...); err != nil {
		t.Fatal(err)
	}
}
// A third object in "limited" fails with 403 QuotaExceeded (poll: enforcement
// is asynchronous); "sibling" accepts writes. "quota disable" restores writes.

for _, args := range [][]string{
	{"reshard", "add", "--bucket", "limited", "--num-shards", "17"},
	{"reshard", "list"},
	{"reshard", "process"},
} {
	if _, err := gateway.Admin(ctx, args...); err != nil {
		t.Fatal(err)
	}
}
stats, err := gateway.Admin(ctx, "bucket", "stats", "--bucket", "limited")
if err != nil {
	t.Fatal(err)
}
t.Logf("bucket stats: %s", stats) // num_shards is 17
```

`reshard process` processes the whole reshard queue, so use it only when the
queue contains your own buckets. See the Ceph
[quota](https://docs.ceph.com/en/tentacle/radosgw/admin/#quota-management) and
[dynamic resharding](https://docs.ceph.com/en/tentacle/radosgw/dynamicresharding/)
documentation.

## Native HTTPS endpoint

`Config.TLS` starts Beast's HTTPS listener next to HTTP, without a proxy. The
certificate must name the host that `S3SecureEndpoint` returns: `localhost` or
`127.0.0.1` for a local Docker engine, or the address given with
`NetworkConfig.WithHostAddress`.

```go
// A test CA and a server certificate for localhost.
caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
now := time.Now()
ca := &x509.Certificate{
	SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
	NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	IsCA: true, BasicConstraintsValid: true,
	KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
}
caDER, _ := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
leaf := &x509.Certificate{
	SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
	DNSNames:    []string{"localhost"},
	IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	NotBefore:   now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	KeyUsage:    x509.KeyUsageDigitalSignature,
	ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
}
leafDER, _ := x509.CreateCertificate(rand.Reader, leaf, ca, &leafKey.PublicKey, caKey)
keyDER, _ := x509.MarshalPKCS8PrivateKey(leafKey)
caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
chainPEM := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), caPEM...)
keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

gateway, err := rgw.Start(ctx, cluster, rgw.Config{
	Name: "secure",
	TLS:  &rgw.TLSConfig{CertificatePEM: chainPEM, PrivateKeyPEM: keyPEM},
})
if err != nil {
	t.Fatal(err)
}
secureEndpoint, err := gateway.S3SecureEndpoint(ctx)
if err != nil {
	t.Fatal(err)
}

roots := x509.NewCertPool()
roots.AppendCertsFromPEM(caPEM)
client := s3.New(s3.Options{
	BaseEndpoint: aws.String(secureEndpoint),
	Region:       gateway.Region,
	Credentials:  credentials.NewStaticCredentialsProvider(gateway.AccessKey, gateway.SecretKey, ""),
	UsePathStyle: true,
	HTTPClient: &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots},
	}},
})
// Give the SUT secureEndpoint and caPEM; client checks the listener here.
if _, err := client.ListBuckets(ctx, &s3.ListBucketsInput{}); err != nil {
	t.Fatal(err)
}
```

The HTTP endpoint (`S3Endpoint`) keeps working and serves the same data on a
different port. A client without the CA fails certificate verification.
Startup checks that the listener presents the configured certificate.
`NetworkConfig.WithMessengerMode` encrypts Ceph messenger traffic only; it
does not enable HTTPS. See Ceph's
[Beast frontend options](https://docs.ceph.com/en/tentacle/radosgw/frontends/#beast).

### Replace the certificate

A test of how the SUT meets a renewed certificate or a changed CA replaces
the material of the running gateway. Beast loads its certificate only when it
starts, so `ReplaceTLS` restarts the gateway:

```go
// renewedChainPEM and renewedKeyPEM are a new certificate and key, signed by
// the same or a new CA.
if err := gateway.ReplaceTLS(ctx, rgw.TLSConfig{
	CertificatePEM: renewedChainPEM, PrivateKeyPEM: renewedKeyPEM,
}); err != nil {
	t.Fatal(err)
}
// Resolve the endpoint again: in bridge mode the restart can map a new port.
secureEndpoint, err := gateway.S3SecureEndpoint(ctx)
if err != nil {
	t.Fatal(err)
}
// Give the SUT the new CA the way it reads its configuration, then assert
// with its new requests.
_ = secureEndpoint
```

- During the restart the gateway refuses connections. Connections established
  before are closed, not moved to the new certificate, and a request in flight
  can fail with an unknown outcome. Only new connections see the new
  certificate.
- `ReplaceTLS` changes no client configuration; trust is the SUT's own.
- When the gateway stopped and fails to start, the error is returned with the
  new material installed and no rollback. To return to the previous
  certificate, call `ReplaceTLS` with it again, which restarts the gateway once
  more.

## Placement targets and storage classes

An application that chooses storage classes or bucket placement needs a
placement target with its pools. Create the pools, create the target with
`placement.Create`, activate it with `Apply`, and place a bucket in it with
`LocationConstraint`:

```go
import "github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"

// Three OSDs for the 2+1 erasure-coded class.
cluster := startCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3)))
for _, pool := range []ceph.PoolConfig{
	{Name: "app-index", Application: "rgw", PGNum: 1},
	{Name: "app-extra", Application: "rgw", PGNum: 1},
	{Name: "app-standard", Application: "rgw", PGNum: 1},
	{Name: "app-cold", Application: "rgw", PGNum: 1,
		ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}},
} {
	if _, err := cluster.CreatePool(ctx, pool); err != nil {
		t.Fatal(err)
	}
}
observer, err := ceph.Observe(cluster)
if err != nil {
	t.Fatal(err)
}
if err := observer.WaitForClean(ctx); err != nil {
	t.Fatal(err)
}

gateway, err := rgw.Start(ctx, cluster, rgw.Config{})
if err != nil {
	t.Fatal(err)
}
inline := false
target, err := placement.Create(ctx, gateway, placement.Config{
	Name: "tiered", IndexPool: "app-index", DataExtraPool: "app-extra",
	InlineData: &inline,
	StorageClasses: []placement.StorageClass{
		{Name: "STANDARD", DataPool: "app-standard"},
		{Name: "STANDARD_IA", DataPool: "app-cold"},
	},
})
if err != nil {
	t.Fatal(err)
}
if err := target.Apply(ctx, gateway); err != nil { // restarts the gateway
	t.Fatal(err)
}
endpoint, err := gateway.S3Endpoint(ctx) // resolve again after the restart
if err != nil {
	t.Fatal(err)
}
client := newS3Client(endpoint, gateway.Region, gateway.AccessKey, gateway.SecretKey)

if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
	Bucket: aws.String("archive"),
	CreateBucketConfiguration: &types.CreateBucketConfiguration{
		LocationConstraint: types.BucketLocationConstraint(target.LocationConstraint),
	},
}); err != nil {
	t.Fatal(err)
}
payload := []byte("archived log")
if _, err := client.PutObject(ctx, &s3.PutObjectInput{
	Bucket:       aws.String("archive"),
	Key:          aws.String("old.log"),
	Body:         bytes.NewReader(payload),
	StorageClass: types.StorageClassStandardIa,
}); err != nil {
	t.Fatal(err)
}
```

To confirm where the data went, list the data pool:
`client.Exec(ctx, []string{"rados", "-p", "app-cold", "ls"})` with `client` from `cluster.ClientContainer(ctx)`.
RGW object names in the data pool do not always contain the S3 key literally.
`target.Status(ctx)` reads the native target and zone mapping; it does not
show that a gateway reloaded them.

- Index and multipart (`DataExtraPool`) pools must be replicated; data pools
  may be erasure coded. `InlineData` false separates object heads and data.
- `Create` refuses an existing target name and never changes the zonegroup
  default or any existing bucket's placement. It stores configuration only;
  `Apply` restarts the gateway it is given, and other gateways of the same
  zone need their own `Apply`.
- The handle records the pool IDs and zone documents it created, and refuses
  a replaced pool or a changed zone. Do not race it with raw `zonegroup`,
  `zone` or `period` edits through `Gateway.Admin`.
- Placement targets are never removed or rolled back; terminate the cluster.
- Lifecycle transitions between classes are configured by the S3 client.
  On Squid 19.2.5, Tentacle 20.2.4 and 20.2.5 and Umbrella 21.2.0, a
  multipart object in a storage class whose data pool is not the default one
  answers `400 InvalidPart` to part-number reads; read it whole or by range.

### A user's default placement and placement tags

With `Tags` on the target, only users with a matching placement tag can create
buckets in it. `SetUserDefault` makes the target a user's default for new
buckets and, with a nonempty `Tags`, replaces the user's placement tags:

```go
// target was created with placement.Config{..., Tags: []string{"premium"}}
// and applied.
user, err := gateway.CreateUser(ctx, rgw.UserConfig{ID: "premium-app"})
if err != nil {
	t.Fatal(err)
}
if err := target.SetUserDefault(ctx, user, placement.UserDefault{
	StorageClass: "STANDARD_IA", Tags: []string{"premium"},
}); err != nil {
	t.Fatal(err)
}
info, err := user.Info(ctx)
if err != nil {
	t.Fatal(err)
}
t.Logf("default %s/%s, tags %v", info.DefaultPlacement, info.DefaultStorageClass, info.PlacementTags)
// Buckets the SUT creates without a LocationConstraint now land in the target.
// Replacing the tags with nonmatching ones (Tags: []string{"revoked"}) revokes
// access to the restricted target for new buckets.
```

Placement tags authorize new bucket placement, not object access, and native
caches can delay them: poll with new requests. `Tags` nil keeps the user's
tags; an explicitly empty list is refused. Existing buckets keep their
placement.

### Placement in a realm

In a realm, every zone needs its own mapping before the metadata master
publishes. Create the target in both clusters, apply it on the master,
import the period into the other cluster and reload its gateway there:

```go
// Create the same pools in both clusters first.
sourcePlacement, err := placement.Create(ctx, ms.Source, config)
if err != nil {
	t.Fatal(err)
}
destinationPlacement, err := placement.Create(ctx, ms.Destination, config)
if err != nil {
	t.Fatal(err)
}
if err := sourcePlacement.Apply(ctx, ms.Source); err != nil { // metadata master publishes
	t.Fatal(err)
}
if err := ms.PullDestinationPeriod(ctx); err != nil {
	t.Fatal(err)
}
if err := destinationPlacement.Reload(ctx, ms.Destination); err != nil {
	t.Fatal(err)
}
// Resolve both S3 endpoints again. Allow time for sync to resume after the
// gateway restarts before checking replicated objects.
```

`Apply` in a realm needs the current metadata master and refuses a staging
period that holds unrelated changes. Serialize it with multisite topology and
sync-policy changes; after an uncertain update or commit, retry `Apply` on the
same handle before another period writer runs. `Reload` never publishes or
pulls a period. See [[RGW Multisite]] for the fixture and Ceph's
[placement and storage classes](https://docs.ceph.com/en/tentacle/radosgw/placement/).

## References

- API reference: [pkg.go.dev](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go) or `go doc` on each package
- Package READMEs: [rgw](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/README.md),
  [rgw/account](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/account/README.md),
  [rgw/placement](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/placement/README.md),
  [rgw/notification](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/notification/README.md),
  [rgw/expect](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/rgw/expect/README.md)
- [Native commands](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/native-commands.md#rgw-administration)
  (`radosgw-admin`, Admin Ops, RGW options) and
  [Known release issues](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/known-release-issues.md#rgw)
- Repository: [README](https://github.com/JSYoo5B/ceph-testcontainers-go#readme)
  and [guides](https://github.com/JSYoo5B/ceph-testcontainers-go/tree/main/docs/guides)
- Purpose and scope: [API purpose and purpose tags](https://github.com/JSYoo5B/ceph-testcontainers-go/blob/main/docs/guides/api-purpose.md)
