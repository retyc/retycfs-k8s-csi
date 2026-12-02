//go:build e2e

// Package e2e runs failure scenarios against the test cluster of doc/testing.md, against the dev
// API: each scenario creates its claims and pods in its own namespace, breaks something, then
// checks that the data is intact and that the driver cleaned up after itself. `make e2e`.
package e2e

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var cluster *Cluster

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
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
	if _, err := c.RetycSpaceIDs(ctx); err != nil {
		return fmt.Errorf("the controller cannot list the storage spaces: %w", err)
	}

	return nil
}
