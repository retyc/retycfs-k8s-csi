# Testing

## Unit tests

```sh
make lint test helm-lint
```

The controller's calls to the Retyc API (`internal/retycclient`) are tested against a fake identity provider and API
(`internal/retycclient/retyctest`): no network needed.

## Against a real API, without a cluster

`test/live` runs the controller's calls (enrollment, `auth status`, quota, create, list, update, add a member, delete) on a
real Retyc API, from this host, as a machine account:

```sh
RETYC_LIVE_API=https://api.example.com \
RETYC_LIVE_ORG=<UUID of a test organization> \
RETYC_LIVE_DIR=<a private directory, kept between runs> \
RETYC_LIVE_MEMBER=<an e-mail to add as viewer, optional> \
go test -tags live -count=1 -v -timeout 20m \
  -ldflags "-X github.com/retyc/retycfs-k8s-csi/internal/retycclient.CoreVersion=$(go list -m -f '{{.Version}}' github.com/retyc/retyc-cli/core)" \
  ./test/live/
```

The first run enrolls a machine in `RETYC_LIVE_DIR` and waits for an administrator to approve it (Organization >
Machines, compare the fingerprint the test logs); the next runs reuse it. The `-ldflags` give the API the Retyc
library's version, which it checks (426 without it). Each run creates and deletes one storage space of 20 GiB.

## Test cluster

k3s in Incus virtual machines, created by OpenTofu, against a real Retyc API: use a test organization. Requires Incus
(initialized with `sudo incus admin init`, its default answers), your user in the `incus-admin` group, OpenTofu
(`tofu`), and an administrator of that organization to approve the machines (the web app, or the `retyc` CLI).

`vm/main.tf` describes the VMs (resources, network) and runs their provisioning, by cloud-init
(`vm/cloud-init-server.yaml`, `vm/cloud-init-agent.yaml`). They run Debian 13 from `images:debian/13/cloud`. Both sit on
their own Incus network, `retycfs`: the server at `192.168.57.10`, the agent at `192.168.57.11`, the host at
`192.168.57.1`.

If Docker runs on the same host, its firewall drops the traffic Incus routes for its VMs: they get no Internet access.
Allow the `retycfs` network through Docker's `DOCKER-USER` chain (see Incus' documentation, "Prevent connectivity issues
with Incus and Docker").

### 1. Configure: `vm/.env` and `vm/.env.local`

Two files in `vm/` say what to deploy. OpenTofu and the Makefile read them.

- **`.env`** is versioned: the team's defaults. Don't put anything personal in it.
- **`.env.local`** is yours: not versioned, never copied into the VMs. Each line overrides the same line of `.env`. It
  also holds your organization.

Create `vm/.env.local` (`chmod 600 vm/.env.local`):

```sh
CLUSTER_CHART=dev                                    # the dev API and this repo's chart (Retyc team only)
RETYC_ORGANIZATION_ID=<UUID of your test organization>
# CLUSTER_MODE=single                                # uncomment to override .env
```

The settings:

| Variable                | Values                                                                                                                                                                               | Default (`.env`)        |
|-------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------|
| `CLUSTER_CHART`         | `prod`: the published chart, against the production API. `dev`: this repo's chart and driver, against the development API (Retyc team only: set it in `.env.local`)                  | `prod`                  |
| `CLUSTER_MODE`          | `multi`: two nodes and a shared Redis cache. `single`: one node, memory cache                                                                                                        | `multi`                 |
| `RETYC_ORGANIZATION_ID` | organization of the cluster-wide identity (a dev one with `dev`, a production one with `prod`); `make vm-helm` passes it as `identity.organizationID`. Empty: tenant identities only | none: `.env.local` only |

Format: `KEY=value`, no quotes, no `export`. Variables exported in your shell are ignored. For one command only:
`make vm-helm CLUSTER_CHART=dev`.

### 2. Start

The VMs, from `vm/`:

```sh
cd vm
tofu init                    # once: fetches the Incus provider
tofu apply                   # one or two VMs, depending on CLUSTER_MODE, provisioned (a few minutes)
```

Then, from the repo root:

```sh
make image-dev vm-load       # dev only: build the driver and load it into the VMs
make vm-helm                 # the chart, in the namespace retycfs-system
make shell-server            # then: kubectl -n retycfs-system get pods (make shell-agent: the agent)
```

From the host, on the server's address:

| Service    | URL                                 |
|------------|-------------------------------------|
| Privatebin | https://192.168.57.10 (self-signed) |
| Jaeger     | http://192.168.57.10:8081           |
| Prometheus | http://192.168.57.10:8082           |
| RetycFS web interface (dev chart) | http://192.168.57.10:8083 |

`make vm-helm` creates `retycfs-system` with the `privileged` Pod Security label and installs the chart with
`identity.organizationID`. The enroller then requests the cluster's machine account; `vm-helm` returns once the pods are
ready, without waiting for the approval. Until it is approved, the claims of `retycfs-rwx*` stay `Pending`. Approve it
from the host:

```sh
incus exec retycfs-csi -- kubectl -n retycfs-system get retycidentity default -o wide   # FINGERPRINT, enrollment
retyc machine requests
retyc machine approve <enrollment-id> --fingerprint XXXX-... -y   # the dev org has no master key: -y confirms
```

The dev values set `image.pullPolicy: IfNotPresent`: the image imported by `make vm-load` is never pulled from a
registry.

The mount pods pull the development CLI (`ghcr.io/retyc/retyc-cli-dev:master`), set in the values; `make image-dev` builds
the driver with `-tags dev` (it honours `RETYC_INSECURE`). To test an unpublished CLI in the mount pods, build its image
in the CLI repository, import it into every node and point `mount.image` at it:

```sh
docker save ghcr.io/retyc/retyc-cli-dev:<tag> | incus exec retycfs-csi -- k3s ctr images import -
docker save ghcr.io/retyc/retyc-cli-dev:<tag> | incus exec retycfs-csi-agent -- k3s ctr images import -   # multi mode
```

`mount.image.tag` of `examples/helm-values/dev-vm-values.yaml` must name the same tag.

After a change: `make image-dev vm-load vm-restart` for the driver, `make vm-helm` for the chart, which first copies
this repo into the server, at `/src` (`make vm-sync`, without `vm/.env.local`). `tofu destroy`, in `vm/`, deletes the
VMs; after a change of `CLUSTER_MODE`, `tofu apply` adds or removes the agent. `make vm-stop` shuts the VMs down,
keeping them; `tofu apply`, in `vm/`, starts them again.

`make vm-helm VALUES=path/to/values.yaml` adds a values file of your own, anywhere on the host, applied after those of
`examples/helm-values/` (it wins over them).

### 3. If something is wrong

- Claims of `retycfs-rwx*` `Pending` with `awaiting approval`: the cluster's `RetycIdentity` is not approved yet (see
  above). `kubectl get retycidentity -A` tells the phase; `Expired` takes the `csi.retycfs.com/retry` annotation
  ([troubleshooting.md](troubleshooting.md#identity-stays-pending-denied-expired-blocked)).
- A machine disabled in Retyc fails the mounts (exit `77`); enable it again.
- A provisioning that failed: `tofu apply` shows the end of its log; all of it with
  `incus exec retycfs-csi -- cat /var/log/cloud-init-output.log`. `tofu apply -replace=incus_instance.server` starts
  again (`incus_instance.agent[0]` for the agent).

## Automated scenarios (`make e2e`)

`test/e2e` (build tag `e2e`) runs failure scenarios against the running test cluster, from the host: the Kubernetes API
on `https://192.168.57.10:6443` (kubeconfig read from the server through `incus exec`, never written to disk),
`kubectl exec` and the node-level commands through `incus exec`. The cluster must be ready: nodes, driver pods and the
`RetycIdentity` `default` `Approved`, checked before any scenario.

```sh
make e2e                                   # every scenario, one after the other (~5 min)
make e2e E2E_RUN=TestKillMountPod/sigkill  # one of them
make e2e E2E_RUN=TestBaseline E2E_KEEP=1   # keep the namespace of a failed scenario
```

Each scenario works in its own namespace (`e2e-<test>-<n>`), with claims of `retycfs-rwx` (uid 1000, cache TTL
10 s), and writes a dataset derived from a seed (about 300 files, ~70 MiB: names, sizes and contents follow from it),
which it checks file by file (SHA-256) through the other node (through the same one in single mode). Once it is over, whether it passed or not, it deletes its
namespace and checks that the driver left nothing behind: no PV, mount pod or mount Secret, no FUSE mount, staging
directory or spool file on the nodes, no storage space in Retyc (listed by `retyc space ls` in a pod of the retyc-cli image
the test starts, with the cluster-wide identity's files, which must have listed it while the claim existed); and that every driver pod is ready, none
restarted, replaced or gone unless the scenario meant it. The preflight also starts Redis again if a run interrupted
during `TestRedisOutage` left it scaled to 0 (Ctrl-C restores it at once).

| Scenario                   | What breaks                                         | What must hold                                                                                                                                 |
|----------------------------|-----------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|
| `TestBaseline`             | nothing                                             | same files on both nodes; a rename and a delete show on the other node; another UID reads but cannot write                                     |
| `TestKillMountPod/sigkill` | SIGKILL of a mount process while a pod writes       | the mount pod is replaced, the writer writes again, its container never restarted; every file it was told written (`cp` checks `close()`) is intact        |
| `TestKillMountPod/delete`  | deletion of that mount pod (drain, then exit)       | the same                                                                                                                                       |
| `TestRedisOutage`          | Redis scaled to 0 for a while (multi mode only)     | the mounts read and write on their memory cache, no mount pod replaced, no container restarted; once Redis is back, writes show on the other node |
| `TestSnapshot`             | nothing (experimental snapshots; skipped without the chart's `retycfs-snapshot` class) | a VolumeSnapshot is ready; a claim restored from it, on the other node, holds the dataset as snapshotted (not the later writes) and is writable; the source PV stays `Released`, its storage space kept, until the snapshot is deleted |

Without Redis, every listing past the CLI's 10 s set-aside waits for its dial timeout (~20 to 30 s): the scenario
allows it and logs the delay.

The VMs run on the same machine: `make e2e` caps Go (`GOMAXPROCS=2`, `-p 1`) and the scenarios run one at a time.
Each claim is a storage space of 20 GiB, the API's floor, deleted with its namespace.

## Scenarios to check

In the server (`make shell-server`, `cd /src`):

- `kubectl apply -f examples/manifests/rwx-test.yaml`: the claim is `Bound`; the writer writes, the reader (another UID)
  gets `Permission denied`.
- A claim without the `csi.retycfs.com/uid` annotation is refused.
- Tenant: `kubectl apply -f examples/manifests/tenant.yaml`; the claim stays `Pending` with the fingerprint in its
  events,
  until the namespace's `RetycIdentity` is approved.
- `csi.retycfs.com/initial-members` on a new claim: the people are members of the storage space, in Retyc.
- Killing a mount process (`sudo pkill -9 -f '^/retyc fs mount'` on its node): the volume comes back within ~20 s,
  without restarting the pods.
- Restarting the node plugin pods cuts no mount.
- Deleting the pods removes their mount pods.
- Two nodes: `kubectl apply -f examples/manifests/retyc-paste.yaml` runs [Retyc Paste](https://github.com/retyc/retyc-paste)
  on each node; a paste created through one is readable at once through the other (Redis).
  With the memory cache, it can take up to a minute.

`kubectl delete -f examples/manifests/rwx-test.yaml` removes the claim and its storage space.
