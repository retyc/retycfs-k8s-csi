package mount

import (
	"errors"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

// A read-only rebind whose remount fails leaves no writable bind behind.
func TestRebindUndoesWritableBind(t *testing.T) {
	var stack []string
	m := &Mounter{
		mountSys: func(source, target, _ string, flags uintptr, _ string) error {
			if flags&unix.MS_REMOUNT != 0 {
				return unix.EPERM
			}
			stack = append(stack, source)

			return nil
		},
		unmountSys: func(string, int) error {
			stack = stack[:len(stack)-1]

			return nil
		},
	}
	err := m.Rebind("/staging", "/target", true)
	if !errors.Is(err, unix.EPERM) {
		t.Fatalf("Rebind = %v, want the remount's error", err)
	}
	if len(stack) != 0 {
		t.Fatalf("binds left = %v, want none", stack)
	}

	// Read-write: no remount, the bind stays.
	if err := m.Rebind("/staging", "/target", false); err != nil || !slices.Equal(stack, []string{"/staging"}) {
		t.Fatalf("Rebind rw = %v, binds %v", err, stack)
	}
}
