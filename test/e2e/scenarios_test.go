//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestBaseline: a claim written through one node and read through the other. The files are the
// same on both sides; a rename and a delete reach the other node within the cache TTL; another UID
// reads but cannot write.
func TestBaseline(t *testing.T) {
	s := Begin(t)
	c := s.NewClaim("data", nil)
	s.StartPod(PodSpec{Name: "writer", Node: s.Server, Claim: c.Name, UID: ownerUID})
	s.StartPod(PodSpec{Name: "reader", Node: s.OtherNode(), Claim: c.Name, UID: 2000})

	d := NewDataset(SmallDataset("baseline"))
	s.WriteDataset("writer", d)
	s.VerifyDataset("writer", d, crossNodeDelay)
	s.VerifyDataset("reader", d, crossNodeDelay)

	// A rename and a delete through the writer.
	renamed, deleted := d.Files[0], d.Files[1]
	script := fmt.Sprintf("cd /data/%s && mv %s %s.moved && rm %s", d.Root, renamed.Path, renamed.Path, deleted.Path)
	if out, err := s.Sh(s.Ctx, s.NS, "writer", script); err != nil {
		t.Fatalf("rename and delete: %v: %s", err, out)
	}
	want := d.Manifest()
	delete(want, d.Root+"/"+deleted.Path)
	delete(want, d.Root+"/"+renamed.Path)
	want[d.Root+"/"+renamed.Path+".moved"] = renamed.SHA256()
	for _, pod := range []string{"writer", "reader"} {
		s.waitDigests(pod, d.Root, want, crossNodeDelay)
	}

	// Only the claim's UID writes.
	out, err := s.Sh(s.Ctx, s.NS, "reader", "touch /data/denied 2>&1")
	if err == nil || !strings.Contains(out+err.Error(), "Permission denied") {
		t.Errorf("a write by UID 2000 should fail with Permission denied, got err=%v, out=%q", err, out)
	}
}

// waitDigests waits until the files under dir, read through a pod, are exactly want.
func (s *Scenario) waitDigests(pod, dir string, want map[string]string, wait time.Duration) {
	s.T.Helper()
	var diffs []string
	err := poll(s.Ctx, wait, 5*time.Second, func(ctx context.Context) (bool, error) {
		got, err := s.Digests(ctx, pod, dir)
		if err != nil {
			return false, err
		}
		diffs = DiffManifest(want, got, 10)

		return len(diffs) == 0, nil
	})
	if err != nil {
		s.T.Fatalf("%s through %s: %v\n%s", dir, pod, err, strings.Join(diffs, "\n"))
	}
}

// writerScript writes /data/w/f<i>, i = 1, 2, … every 0.3 s until /tmp/stop exists (then logs
// "done" and idles, for the test to exec in it), each file
// the output of `seq 1 n` (n from i), and logs "ok i n" when cp succeeded (cp checks close(),
// which returns the upload's error: a success means the file is stored), "fail i n" otherwise.
const writerScript = `mkdir -p /data/w
i=0
while [ ! -e /tmp/stop ]; do
  i=$((i+1)); n=$((1000 + i * 37 % 5000))
  seq 1 $n > /tmp/f
  if cp /tmp/f /data/w/f$i 2>/tmp/err; then echo "ok $i $n"; else echo "fail $i $n $(head -c 200 /tmp/err)"; fi
  sleep 0.3
done
echo done
trap 'exit 0' TERM; while true; do sleep 1; done`

// writerLog parses the writer's log: the files it reported written (name → seq length) and the
// number of failures.
func writerLog(log string) (ok map[string]int, fails int, done bool) {
	ok = map[string]int{}
	for line := range strings.SplitSeq(log, "\n") {
		f := strings.Fields(line)
		switch {
		case len(f) == 3 && f[0] == "ok":
			n, _ := strconv.Atoi(f[2])
			ok["w/f"+f[1]] = n
		case len(f) > 0 && f[0] == "fail":
			fails++
		case line == "done":
			done = true
		}
	}

	return ok, fails, done
}

// TestKillMountPod: the mount pod of a node dies while a pod writes through it, by SIGKILL of its
// process or by deletion. The driver brings the mount back without restarting the application
// pod, which writes again; every file it was told written is intact, seen from the other node; the
// dataset written before is intact through the node that lost its mount.
func TestKillMountPod(t *testing.T) {
	kills := []struct {
		name string
		kill func(s *Scenario, c Claim, node string)
	}{
		{"sigkill", func(s *Scenario, c Claim, node string) {
			// pkill exits 1 when nothing matched: the test would kill nothing. Anchored, so that it
			// does not match (and kill) the shell that runs it.
			pattern := "^/retyc fs mount retyc://" + c.Handle
			if out, err := s.NodeShell(s.Ctx, node, "pkill -9 -f '"+pattern+"'"); err != nil {
				s.T.Fatalf("pkill %q on %s: %v %s", pattern, node, err, out)
			}
		}},
		{"delete", func(s *Scenario, c Claim, node string) {
			if err := s.Kube.CoreV1().Pods(s.DriverNS).Delete(s.Ctx, MountPodName(node, c.Handle),
				metav1.DeleteOptions{}); err != nil {
				s.T.Fatalf("deleting the mount pod: %v", err)
			}
		}},
	}
	for _, k := range kills {
		t.Run(k.name, func(t *testing.T) {
			s := Begin(t)
			c := s.NewClaim("data", nil)
			// The writer, whose mount dies, on the agent: the dataset goes in through the server
			// (WriteDataset).
			node := s.OtherNode()
			s.StartPod(PodSpec{Name: "writer", Node: node, Claim: c.Name, UID: ownerUID, Script: writerScript})
			s.StartPod(PodSpec{Name: "reader", Node: s.Server, Claim: c.Name, UID: ownerUID})
			d := NewDataset(SmallDataset("kill-" + k.name))
			s.WriteDataset("reader", d)
			// busybox tar does not check close(): verify before the kill, which must not take
			// the blame for a failed upload.
			s.VerifyDataset("reader", d, crossNodeDelay)

			before, err := s.MountPod(s.Ctx, c, node)
			if err != nil {
				t.Fatalf("mount pod of the writer's node: %v", err)
			}
			s.waitWrites("writer", 5, time.Minute)
			started := s.ContainerStarted("writer")
			start := time.Now()
			k.kill(s, c, node)
			after := s.WaitMountPodReplaced(c, node, before.UID)
			t.Logf("mount pod %s replaced and ready in %s", after.Name, time.Since(start).Round(time.Second))

			// The writer writes again through the mount that came back, without a restart.
			okNow, _, _ := writerLog(s.Logs("writer"))
			s.waitWrites("writer", len(okNow)+5, recoveryTimeout)
			if s.ContainerStarted("writer") != started {
				t.Errorf("the writer's container restarted: the mount should come back without a restart")
			}
			s.stopWriter("writer")
			ok, fails, _ := writerLog(s.Logs("writer"))
			t.Logf("writer: %d files written, %d failures during the outage", len(ok), fails)

			want := map[string]string{}
			for p, n := range ok {
				want[p] = SeqSHA256(n)
			}
			s.waitWrittenFiles("reader", want, crossNodeDelay)
			s.VerifyDataset("writer", d, crossNodeDelay)
		})
	}
}

// waitWrites waits for a writer pod to log at least n successful writes.
func (s *Scenario) waitWrites(pod string, n int, wait time.Duration) {
	s.T.Helper()
	var got int
	err := poll(s.Ctx, wait, 2*time.Second, func(ctx context.Context) (bool, error) {
		log, err := s.logs(ctx, pod)
		ok, _, _ := writerLog(log)
		got = len(ok)

		return got >= n, err
	})
	if err != nil {
		s.T.Fatalf("%s: %d successful writes, want %d: %v\n%s", pod, got, n, err, tail(s.Logs(pod), 10))
	}
}

// stopWriter asks a writer pod to stop and waits for its last file.
func (s *Scenario) stopWriter(pod string) {
	s.T.Helper()
	if _, err := s.Sh(s.Ctx, s.NS, pod, "touch /tmp/stop"); err != nil {
		s.T.Fatalf("stopping %s: %v", pod, err)
	}
	err := poll(s.Ctx, time.Minute, time.Second, func(ctx context.Context) (bool, error) {
		log, err := s.logs(ctx, pod)
		_, _, done := writerLog(log)

		return done, err
	})
	if err != nil {
		s.T.Fatalf("%s did not stop: %v", pod, err)
	}
}

// waitWrittenFiles waits until every file of want reads, through a pod, with its digest. Other
// files may exist: a write that failed may leave its file behind.
func (s *Scenario) waitWrittenFiles(pod string, want map[string]string, wait time.Duration) {
	s.T.Helper()
	var bad []string
	err := poll(s.Ctx, wait, 5*time.Second, func(ctx context.Context) (bool, error) {
		got, err := s.Digests(ctx, pod, "w")
		if err != nil {
			return false, err
		}
		bad = bad[:0]
		for p, sum := range want {
			switch g, ok := got[p]; {
			case !ok:
				bad = append(bad, "missing "+p)
			case g != sum:
				bad = append(bad, "corrupted "+p)
			}
		}

		return len(bad) == 0, nil
	})
	if err != nil {
		if len(bad) > 10 {
			bad = append(bad[:10], fmt.Sprintf("... and %d more", len(bad)-10))
		}
		s.T.Fatalf("files the writer was told written, through %s: %v\n%s", pod, err, strings.Join(bad, "\n"))
	}
	s.T.Logf("%d written files verified through %s", len(want), pod)
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}

	return strings.Join(lines, "\n")
}

// TestRedisOutage: the shared cache (Redis) goes away for a minute (its StatefulSet scaled to 0).
// The mounts keep working on their private memory cache: the dataset reads, a new file writes and
// reads back; no mount pod dies, no application pod restarts. Once Redis is back, a file written
// on one node shows on the other within the cache TTL.
func TestRedisOutage(t *testing.T) {
	const outageDelay = 5 * time.Minute
	s := Begin(t)
	if s.Agent == "" {
		t.Skip("single mode: no Redis")
	}
	s.AllowRestarts("retycfs-csi-redis")
	c := s.NewClaim("data", nil)
	s.StartPod(PodSpec{Name: "a", Node: s.Server, Claim: c.Name, UID: ownerUID})
	s.StartPod(PodSpec{Name: "b", Node: s.Agent, Claim: c.Name, UID: ownerUID})
	d := NewDataset(SmallDataset("redis"))
	s.WriteDataset("a", d)
	s.VerifyDataset("b", d, crossNodeDelay)
	mountUIDs := map[string]string{}
	for _, node := range s.Nodes() {
		p, err := s.MountPod(s.Ctx, c, node)
		if err != nil {
			t.Fatalf("mount pod on %s: %v", node, err)
		}
		mountUIDs[node] = string(p.UID)
	}

	started := map[string]time.Time{}
	for _, pod := range []string{"a", "b"} {
		started[pod] = s.ContainerStarted(pod)
	}

	// Registered before the scale, which may apply and still return an error; it runs before the
	// scenario's teardown (cleanups run last-in first-out). An interrupted run is TestMain's.
	t.Cleanup(func() { restoreRedis(t) })
	redisStopped.Store(true)
	if out, err := s.Kubectl(s.Ctx, nil, "-n", s.DriverNS, "scale", redisSTS, "--replicas=0"); err != nil {
		t.Fatalf("stopping Redis: %v %s", err, out)
	}
	if err := poll(s.Ctx, 2*time.Minute, 2*time.Second, func(ctx context.Context) (bool, error) {
		pods, err := s.Kube.CoreV1().Pods(s.DriverNS).List(ctx, metav1.ListOptions{
			LabelSelector: "app.kubernetes.io/name=redis",
		})

		return err == nil && len(pods.Items) == 0, err
	}); err != nil {
		t.Fatalf("Redis still running: %v", err)
	}
	t.Log("Redis stopped")

	// The mounts work without it, slowly: the CLI sets the store aside for 10 s only, then tries
	// it again, and each try waits for its dial timeout (~20 s) against a Service without
	// endpoints. The test bounds the delay generously and logs it.
	start := time.Now()
	if out, err := s.Sh(s.Ctx, s.NS, "a", "ls /data/"+d.Root+" >/dev/null"); err != nil {
		t.Fatalf("listing without Redis: %v %s", err, out)
	}
	t.Logf("a listing without Redis took %s", time.Since(start).Round(100*time.Millisecond))
	s.VerifyDataset("a", d, outageDelay)
	s.VerifyDataset("b", d, outageDelay)
	s.writeSeq("a", "during-outage", 4321)
	s.waitDigests("a", "during-outage", map[string]string{"during-outage": SeqSHA256(4321)}, outageDelay)

	restoreRedis(t)
	t.Log("Redis back")
	s.writeSeq("a", "after-outage", 1234)
	for _, pod := range []string{"a", "b"} {
		// The mounts may still be waiting out a dial timeout, then go back to Redis.
		s.waitDigests(pod, "during-outage", map[string]string{"during-outage": SeqSHA256(4321)}, outageDelay)
		s.waitDigests(pod, "after-outage", map[string]string{"after-outage": SeqSHA256(1234)}, outageDelay)
	}
	for _, node := range s.Nodes() {
		p, err := s.MountPod(s.Ctx, c, node)
		if err != nil || string(p.UID) != mountUIDs[node] {
			t.Errorf("the mount pod on %s was replaced during the outage (%v)", node, err)
		}
	}
	for _, pod := range []string{"a", "b"} {
		if s.ContainerStarted(pod) != started[pod] {
			t.Errorf("the container of pod %s restarted", pod)
		}
	}
}

// writeSeq writes `seq 1 n` to /data/<name> through a pod (cp: close() checked).
func (s *Scenario) writeSeq(pod, name string, n int) {
	s.T.Helper()
	script := fmt.Sprintf("seq 1 %d > /tmp/seq && cp /tmp/seq /data/%s", n, name)
	if out, err := s.Sh(s.Ctx, s.NS, pod, script); err != nil {
		s.T.Fatalf("writing %s through %s: %v %s", name, pod, err, out)
	}
}

// redisSTS is the chart's Redis (subchart, release retycfs-csi).
const redisSTS = "statefulset/retycfs-csi-redis"

// redisStopped tells that a scenario scaled Redis to 0 and has not scaled it back.
var redisStopped atomic.Bool

// restoreRedis scales Redis back to 1 and waits for it, if a scenario stopped it.
func restoreRedis(t testing.TB) {
	if !redisStopped.Load() {
		return
	}
	if err := startRedis(); err != nil {
		t.Errorf("%v", err)
	}
}

// startRedis scales Redis to 1 and waits for it to be ready.
func startRedis() error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if out, err := cluster.Kubectl(ctx, nil, "-n", cluster.DriverNS, "scale", redisSTS, "--replicas=1"); err != nil {
		return fmt.Errorf("starting Redis again: %w %s", err, out)
	}
	if out, err := cluster.Kubectl(ctx, nil, "-n", cluster.DriverNS, "rollout", "status", redisSTS,
		"--timeout=3m"); err != nil {
		return fmt.Errorf("redis not back: %w %s", err, out)
	}
	redisStopped.Store(false)

	return nil
}
