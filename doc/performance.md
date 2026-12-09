# Performance tuning

A RetycFS volume is a FUSE mount of the Retyc API (see [architecture.md](architecture.md#mount-pods)): every file
written is encrypted and sent when it is closed, every listing comes from the API or the listing cache. What makes it
slow is rarely bandwidth: it is the number of round trips to the API, how many run at once, and how long the API takes
to store what it receives. This page lists the settings that change that, per claim and for the whole cluster, and
what each one costs.

None of them applies to a running mount: a claim's annotations, the chart's `mount.*` and `cache.*` values are read
when a node mounts the volume (see [architecture.md](architecture.md#settings-read-at-stage)). Restart the consumers of
the volume on the node, or wait for the next mount, to see a change.

## Where the settings go

| Scope                     | How                                                                                     |
|---------------------------|-----------------------------------------------------------------------------------------|
| One claim                 | PVC annotations `csi.retycfs.com/*` ([configuration.md](configuration.md#pvc-annotations)) |
| Every mount pod           | `mount.extraEnv` in the chart values: variables of the CLI (`RETYC_*`), the defaults of every claim |
| Mount pod resources       | `mount.resources` in the chart, or the `csi.retycfs.com/mount-*` annotations per claim |

The driver turns most annotations into `retyc fs mount` flags, and passes a flag only when the annotation asks for
something other than the CLI's default. A flag wins over a variable, so a variable set in `mount.extraEnv` is the
default of every claim that does not set the annotation; but an annotation set to `false` passes no flag at all, and
cannot turn off a variable set to `true`. The `csi.retycfs.com/api-concurrency-*` annotations, which have no flag,
set the `RETYC_API_CONCURRENCY_*` variable of the mount pod instead, replacing the one of `mount.extraEnv`.

## Writes

### Many small files: upload concurrency

`csi.retycfs.com/api-concurrency-upload` (default `4`, `1` to `32`) is both the chunks of one file sent at once and
the files a mount pod sends at once. With the default, a `tar -x` or a `cp -r` of thousands of small files is sent four
at a time, each one waiting for the API's answer: a few dozen files a second, and an unstage that takes minutes to
drain the rest (see [architecture.md](architecture.md#limitations)).

```yaml
metadata:
  annotations:
    csi.retycfs.com/api-concurrency-upload: "16"
```

Every request shares one HTTP/2 connection per mount pod: a higher value hides the API's latency, it does not add
bandwidth. It loads the API more, and the API limits requests per IP address (see [Rate limiting](#rate-limiting)).

### Unsafe write

By default the API answers an upload once the data is stored. With unsafe write it answers as soon as it has received
the chunk and stores it in the background: `close` returns much sooner, which shows most on small files.

- One claim: `csi.retycfs.com/unsafe-write: "true"`.
- Every claim: `RETYC_API_UNSAFE_WRITE=true` in `mount.extraEnv`.

**The cost is durability.** A background store that fails is reported to nobody: the application saw its `close`
succeed, and the file can no longer be read ("chunk missing on the server"). Keep it off for data that exists nowhere
else (archives, the only copy of a backup); consider it for data that can be produced again (caches, build outputs,
test data).

### The spool

A file being written is kept on the node, under `mount.spoolDir` (`/var/lib/retycfs-csi/spool`), until it is sent. Put
it on a local disk fast enough for the writes, with room for the largest burst of files waiting to be sent: the spool
has no size limit of its own, and a full disk fails the write with `ENOSPC`.

### Deletes

`csi.retycfs.com/background-delete: "true"` makes `unlink` return at once; the file is deleted at the API afterwards, a
few at a time (`api-concurrency-upload` again). An `rm -rf` of many files becomes much faster, but a delete the
API refuses, or that is not sent before the mount stops, is only logged: the file comes back.

## Reads and listings

### Listing cache

`csi.retycfs.com/cache-ttl` (default `1m`) is how long a folder listing, a name looked up and the storage space's stats
are trusted before asking the API again. Longer means fewer requests, and changes made by another node or another Retyc
client seen later.

`cache.store: redis` (see [configuration.md](configuration.md#cache)) shares the listings between every mount pod of the
cluster: what one node listed, the others do not ask again. It matters with several nodes, or several claims on one
storage space.

### Warmup

`csi.retycfs.com/warmup: "true"` lists the whole tree in the background once mounted, so that the first walk (`find`,
`ls -R`, a backup tool) is answered from the cache; `csi.retycfs.com/warmup-depth` bounds the levels listed. It only
pays with a long cache TTL or a shared Redis cache: listings older than the TTL are asked again anyway.

### API concurrency

All three take `1` to `32` (the chart's admission policy refuses anything else), per claim with an annotation, or for
every claim with the matching variable in `mount.extraEnv`; the annotation wins:

| Annotation `csi.retycfs.com/…` | Variable                         | Default | What it bounds                                                                                                          |
|--------------------------------|----------------------------------|---------|-------------------------------------------------------------------------------------------------------------------------|
| `api-concurrency-upload`       | `RETYC_API_CONCURRENCY_UPLOAD`   | `4`     | files sent at once, chunks of one file sent at once, background deletes ([above](#many-small-files-upload-concurrency)) |
| `api-concurrency-list`         | `RETYC_API_CONCURRENCY_LIST`     | `4`     | pages of a large folder fetched at once                                                                                 |
| `api-concurrency-download`     | `RETYC_API_CONCURRENCY_DOWNLOAD` | `4`     | 8 MB chunks of one file downloaded at once                                                                              |

```yaml
# Every mount pod of the cluster:
mount:
  extraEnv:
    - {name: RETYC_API_CONCURRENCY_LIST, value: '8'}
```

A download holds up to twice `api-concurrency-download` decrypted chunks in memory, per file being read: at `16`,
256 MB for one file, above the default memory limit of a mount pod (384 Mi). Raise the limit with it (below).

### `ls -l` on large folders

`RETYC_MOUNT_READDIR_PLUS=true` sends the attributes of the entries with a listing: fewer requests for `ls -l` and the
tools that `stat` every file, more memory (an inode per entry listed).

## Mount pod resources

The default mount pod requests `50m` CPU and `96Mi`, with a `384Mi` memory limit and no CPU limit. Encryption and
decryption are CPU work: a mount pod that sends or reads a lot needs more than its request to keep up on a busy node.
Memory grows with the files in transit, the download concurrency and, with `cache.store: memory`, the listing cache
(about 1.4 kB per file the kernel holds).

```yaml
metadata:
  annotations:
    csi.retycfs.com/mount-cpu-request: "500m"
    csi.retycfs.com/mount-memory-request: "256Mi"
    csi.retycfs.com/mount-memory-limit: "1Gi"
```

`mount.maxResources` caps what an annotation may ask for (see [configuration.md](configuration.md#mount-pods)).

## Rate limiting

The API limits requests per source IP address: every mount pod of a cluster behind one NAT shares the same budget.
Raising the concurrency of many mount pods at once can make things slower, not faster. A throttled request waits the
pause the API asks for and is sent again; the mount pod's log says so:

```
API rate limit: throttled from 10:42:07 to 10:42:08 (1.02s), 12 refusal(s), 12 request(s) held back
```

`RETYC_API_RETRY_MAX_WAIT` (default `30s`) and `RETYC_API_RETRY_MAX_ATTEMPTS` (default `10`) bound how long a request
keeps waiting before it fails.

## Measuring

- The mount pods serve Prometheus metrics on port 9567 (`metrics.podMonitor.enabled` creates the PodMonitor, see
  [configuration.md](configuration.md#metrics)).
- `cat <mountpoint>/.retycfs/accesslog`, from a pod of the volume, shows the operations as they happen.
- With `OTEL_EXPORTER_OTLP_ENDPOINT` in `mount.extraEnv`, the mount pods export their traces over OTLP: the time spent
  in each API request.

Change one setting at a time, on the same data: the latency to the API varies more between environments than most of
these settings do.

## Example

A claim for a build cache, many small files that can be produced again:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: build-cache
  annotations:
    csi.retycfs.com/uid: "1000"
    csi.retycfs.com/unsafe-write: "true"
    csi.retycfs.com/background-delete: "true"
    csi.retycfs.com/cache-ttl: "5m"
    csi.retycfs.com/api-concurrency-upload: "16"
    csi.retycfs.com/mount-cpu-request: "500m"
spec:
  storageClassName: retycfs-rwx
  accessModes: [ReadWriteMany]
  resources:
    requests:
      storage: 20Gi
```
