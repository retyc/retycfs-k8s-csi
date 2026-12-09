# Performance tuning

A RetycFS volume is a FUSE mount of the Retyc API (see [architecture.md](architecture.md#mount-pods)): every file
written is encrypted and sent when it is closed, every listing comes from the API or the listing cache. What makes it
slow is rarely bandwidth: it is the number of round trips to the API, how many run at once, and how long the API takes
to store what it receives. This page lists the settings that change that, per claim and for the whole cluster, and
what each one costs.

None of them applies to a running mount: a claim's annotations, the chart's `mount.*` and `cache.*` values are read
when a node mounts the volume (see [architecture.md](architecture.md#settings-read-at-stage)). Restart the consumers of
the volume on the node, or wait for the next mount, to see a change.

## The annotations at a glance

Tune a claim with its annotations: they apply to that volume only. Their values and formats are in
[configuration.md](configuration.md#pvc-annotations); this page says when each one pays, and what it costs.

| Annotation `csi.retycfs.com/…`  | Faster                                           | The cost                                                               |
|---------------------------------|--------------------------------------------------|------------------------------------------------------------------------|
| `unsafe-write`                  | `close` of a written file, small files above all | a store that fails afterwards is reported to nobody: the file is lost  |
| `background-delete`             | `unlink`, `rm -rf`                               | a delete that fails, or is not sent before the unmount, is only logged |
| `cache-ttl`                     | `ls`, `stat`, path lookups                       | changes made elsewhere (another node, another Retyc client) seen later |
| `warmup`                        | the first walk of the tree                       | a full listing of the tree at each mount, more memory                  |
| `api-concurrency-upload`        | many files written at once                       | more load on the API, rate limiting                                    |
| `api-concurrency-list`          | listing of large folders                         | more load on the API                                                   |
| `api-concurrency-download`      | reading large files                              | memory, per file being read                                            |
| `mount-cpu-*`, `mount-memory-*` | encryption, large transfers                      | resources of the node                                                  |

`unsafe-write` and `background-delete` trade a guarantee for speed: keep them for data that can be produced again.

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
set the `RETYC_API_CONCURRENCY_*` variable of the mount pod instead, replacing the one of `mount.extraEnv`. Prefer the
annotations: keep `mount.extraEnv` for what has none (`RETYC_MOUNT_READDIR_PLUS`, the retries, the traces).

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

```yaml
metadata:
  annotations:
    csi.retycfs.com/unsafe-write: "true"
```

**The cost is durability.** A background store that fails is reported to nobody: the application saw its `close`
succeed, and the file can no longer be read ("chunk missing on the server"). Keep it off for data that exists nowhere
else (archives, the only copy of a backup); consider it for data that can be produced again (caches, build outputs,
test data).

### The spool

A file being written is kept on the node, under `mount.spoolDir` (`/var/lib/retycfs-csi/spool`), until it is sent. Put
it on a local disk fast enough for the writes, with room for the largest burst of files waiting to be sent: the spool
has no size limit of its own, and a full disk fails the write with `ENOSPC`.

### Deletes

By default `unlink` waits for the API to delete the file: an `rm -rf` of thousands of files is one round trip per file.
With `csi.retycfs.com/background-delete: "true"`, `unlink` returns at once and the file is deleted at the API
afterwards, a few at a time (`api-concurrency-upload` again).

```yaml
metadata:
  annotations:
    csi.retycfs.com/background-delete: "true"
```

**The cost is the guarantee of the delete.** A successful `rm` no longer proves the file is gone: a delete the API
refuses, or that is not sent before the mount stops, is only logged, and the file comes back. A cleanup job that must
free space, or remove data for good, should keep it off.

## Reads and listings

### Listing cache

`csi.retycfs.com/cache-ttl` (default `1m`) is how long a folder listing, a name looked up and the storage space's stats
are trusted before asking the API again. Every `ls`, `stat` or path lookup past that delay is a round trip to the API:
a tool that walks the tree again and again (a backup, a build, a web server checking its files) gains the most.

```yaml
metadata:
  annotations:
    csi.retycfs.com/cache-ttl: "10m"
```

**The cost is freshness.** What the mount pod writes itself is seen at once; what another node, or another Retyc client,
changes in the storage space is seen up to one TTL later. Keep the default, or shorter, for a volume written from
several places at once; go longer for data written from one place, or rarely.

`cache.store: redis` (see [configuration.md](configuration.md#cache)) shares the listings between every mount pod of the
cluster: what one node listed, the others do not ask again. It matters with several nodes, or several claims on one
storage space.

### Warmup

`csi.retycfs.com/warmup: "true"` lists the storage space's folders in the background once mounted, like a `find` run
right after the stage, so that the first walk (an application scanning its volume at startup, `ls -R`, a backup tool)
is answered from the cache. Only names and attributes are listed, never file contents. The mount does not wait for it:
the stage ends as soon as the mount is ready, and the walk stops when the unstage begins.

- The listings stay fresh for the cache TTL only: with the memory cache and the default TTL, the gain is gone a minute
  later. Pair it with a longer `cache-ttl` or with `cache.store: redis`: with Redis, a node mounting a volume another
  node has already warmed fetches almost nothing.
- Each mount pod walks the tree: a volume used on N nodes is walked N times (mostly from Redis with it), and again
  whenever a mount pod is recreated. The walk shares the API listing slots with the refreshes of expired listings.
- On a large tree with the memory cache, the mount pod holds every listing: raise `mount-memory-limit` if needed, or
  bound the levels listed with `csi.retycfs.com/warmup-depth`.

### API concurrency

Set per claim with an annotation, or for every claim with the matching variable in `mount.extraEnv`; the annotation
wins:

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
