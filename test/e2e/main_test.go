//go:build e2e

// Package e2e runs failure scenarios against the test cluster of doc/testing.md, against the dev
// API: each scenario creates its claims and pods in its own namespace, breaks something, then
// checks that the data is intact and that the driver cleaned up after itself. `make e2e`.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var cluster *Cluster

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute) // ensureRedis may wait for Redis
	c, err := connect(ctx)
	if err == nil {
		err = preflight(ctx, c)
	}
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: the test cluster is not ready:", err)
		os.Exit(1)
	}
	cluster = c
	// Ctrl-C (or a kill) would skip the scenario's cleanups: put Redis back before leaving. The
	// -timeout panic skips this too; the next run's preflight starts Redis again.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigs
		if redisStopped.Load() {
			fmt.Fprintln(os.Stderr, "e2e: interrupted, starting Redis again")
			if err := startRedis(); err != nil {
				fmt.Fprintln(os.Stderr, "e2e:", err)
			}
		}
		os.Exit(130)
	}()
	os.Exit(m.Run())
}

// preflight checks the cluster before any scenario: the nodes ready, the cluster-wide identity
// approved, every pod of the driver ready, and the controller able to reach Retyc.
func preflight(ctx context.Context, c *Cluster) error {
	for _, n := range c.Nodes() {
		node, err := c.Kube.CoreV1().Nodes().Get(ctx, n, metav1.GetOptions{})
		if err != nil {
			return err
		}
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue {
				return fmt.Errorf("node %s not ready", n)
			}
		}
	}
	out, err := c.Kubectl(ctx, nil, "get", "retycidentity", "-n", c.DriverNS, "default",
		"-o", "jsonpath={.status.phase}")
	if err != nil {
		return err
	}
	if out != "Approved" {
		return fmt.Errorf("RetycIdentity default is %q, not Approved (doc/testing.md)", out)
	}
	pods, err := c.Kube.CoreV1().Pods(c.DriverNS).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for _, p := range pods.Items {
		if !podReady(&p) {
			return fmt.Errorf("pod %s/%s not ready", c.DriverNS, p.Name)
		}
	}
	if c.Agent != "" {
		// A run killed during TestRedisOutage leaves Redis at 0 replicas: no pod to be unready
		// above, but every new mount fails.
		if err := ensureRedis(ctx, c); err != nil {
			return err
		}
	}
	if _, err := c.RetycSpaceIDs(ctx); err != nil {
		return fmt.Errorf("the controller cannot list the storage spaces: %w", err)
	}

	return nil
}

// ensureRedis checks that the chart's Redis runs, and starts it again if a previous run left it
// scaled to 0.
func ensureRedis(ctx context.Context, c *Cluster) error {
	sts, err := c.Kube.AppsV1().StatefulSets(c.DriverNS).Get(ctx, "retycfs-csi-redis", metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("reading Redis' StatefulSet: %w", err)
	}
	if sts.Spec.Replicas != nil && *sts.Spec.Replicas == 0 {
		fmt.Fprintln(os.Stderr, "e2e: Redis was left scaled to 0 by a previous run, starting it again")
		cluster = c
		if err := startRedis(); err != nil {
			return err
		}
		if sts, err = c.Kube.AppsV1().StatefulSets(c.DriverNS).Get(ctx, sts.Name, metav1.GetOptions{}); err != nil {
			return err
		}
	}
	if sts.Status.ReadyReplicas < 1 {
		return errors.New("redis is not ready")
	}

	return nil
}
