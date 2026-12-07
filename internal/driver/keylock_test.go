package driver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/retyc/retycfs-k8s-csi/internal/mountpod"
)

// Waiting for a key held by another gives up at the waiter's deadline; the key stays usable.
func TestKeyLockContext(t *testing.T) {
	var l keyLock
	unlock, err := l.Lock(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := l.Lock(ctx, "a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Lock of a held key = %v, want DeadlineExceeded", err)
	}
	other, err := l.Lock(context.Background(), "b")
	if err != nil {
		t.Fatalf("Lock of another key = %v", err)
	}
	other()
	unlock()
	again, err := l.Lock(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	again()
	if len(l.locks) != 0 {
		t.Fatalf("%d keys left", len(l.locks))
	}
}

// A stage waits for an operation already under way on the volume no longer than its deadline.
func TestNodeStageLockDeadline(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	unlock, err := e.s.locks.Lock(context.Background(), testVolume)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	e.setVolData(e.staging, true)
	if _, err := e.s.NodeStageVolume(ctx, e.stageRequest(nil)); status.Code(err) != codes.Aborted {
		t.Fatalf("stage with the volume locked = %v, want Aborted", err)
	}
	_, err = e.s.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: testVolume, StagingTargetPath: e.staging})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("unstage with the volume locked = %v, want Aborted", err)
	}
}

// A repair that hangs (here the host preparation) is cut at its deadline: Recover returns.
func TestRecoverRepairDeadline(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stageReady()
	e.exit(137, "")
	e.s.Recover(context.Background()) // counts the exit
	e.advance(time.Minute)
	e.s.repairTimeout = 100 * time.Millisecond
	e.s.Pods.Prepare = func(ctx context.Context, _ *mountpod.Spec) error {
		<-ctx.Done()

		return ctx.Err()
	}
	done := make(chan struct{})
	go func() {
		e.s.Recover(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Recover still waits for a hung repair")
	}
}
