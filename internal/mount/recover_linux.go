package mount

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// Detach lazily unmounts target (MNT_DETACH): a dead FUSE mount still referenced by a pod's
// bind mount or an open file would refuse a plain unmount with EBUSY.
func (m *Mounter) Detach(target string) error {
	if err := unix.Unmount(target, unix.MNT_DETACH); err != nil && !errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("detaching %s: %w", target, err)
	}

	return nil
}

// Rebind bind-mounts source on top of whatever is mounted on target, without unmounting it
// first. That is what lets a running pod see a recovered volume: its container's mount of the
// volume is a copy of target's mount, and with mountPropagation HostToContainer a mount stacked
// on target propagates into that copy, whereas unmounting target and mounting it anew would not.
// The raw syscall, not `mount`: util-linux stats target first, which a dead FUSE mount answers
// with ENOTCONN. The layers left below are removed by Unpublish.
//
// A bind that cannot be made read-only is unmounted again: a read-only volume is never left
// writable, and the next repair tries anew.
func (m *Mounter) Rebind(source, target string, readonly bool) error {
	mount, unmount := unix.Mount, unix.Unmount
	if m.mountSys != nil {
		mount = m.mountSys
	}
	if m.unmountSys != nil {
		unmount = m.unmountSys
	}
	if err := mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind mount %s %s: %w", source, target, err)
	}
	if !readonly {
		return nil
	}
	if err := mount("", target, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		if uerr := unmount(target, 0); uerr != nil {
			return fmt.Errorf("remounting %s read-only: %w; and unmounting the writable bind: %w", target, err, uerr)
		}

		return fmt.Errorf("remounting %s read-only: %w (bind undone)", target, err)
	}

	return nil
}
