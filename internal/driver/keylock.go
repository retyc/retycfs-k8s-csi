package driver

import (
	"context"
	"sync"
)

// keyLock serializes operations per key (a volume ID): NodeStageVolume, NodeUnstageVolume and
// the recovery of one volume must not interleave, while different volumes proceed in parallel.
type keyLock struct {
	mu    sync.Mutex
	locks map[string]*keyLockEntry
}

type keyLockEntry struct {
	held chan struct{} // holds a value while the key is locked
	refs int
}

// Lock locks key and returns its unlock function, or ctx's error once ctx is done first: a call
// waiting for another operation on the volume gives up at its own deadline.
func (l *keyLock) Lock(ctx context.Context, key string) (unlock func(), err error) {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = map[string]*keyLockEntry{}
	}
	e, ok := l.locks[key]
	if !ok {
		e = &keyLockEntry{held: make(chan struct{}, 1)}
		l.locks[key] = e
	}
	e.refs++
	l.mu.Unlock()

	select {
	case e.held <- struct{}{}:
	case <-ctx.Done():
		l.release(key, e)

		return nil, ctx.Err()
	}

	return func() {
		<-e.held
		l.release(key, e)
	}, nil
}

func (l *keyLock) release(key string, e *keyLockEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e.refs--
	if e.refs == 0 {
		delete(l.locks, key)
	}
}
