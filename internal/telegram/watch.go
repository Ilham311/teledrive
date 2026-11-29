package telegram

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/gotd/td/tg"
)

// UpdateListener is called once per received update batch.
type UpdateListener func(ctx context.Context, u tg.UpdatesClass) error

type listenerEntry struct {
	name string
	fn   UpdateListener
}

// Watcher is the fan-out hub between the MTProto update stream and the
// features that opt in (e.g. the music auto-trigger). The handler is
// registered on the gotd client once at construction, so later Register
// calls are safe. Note the handler's presence is what enables update polling
// in gotd at all; with no listeners it is a no-op and each feature only sees
// updates after it registers.
type Watcher struct {
	mu        sync.Mutex
	listeners []listenerEntry
}

func NewWatcher() *Watcher {
	return &Watcher{}
}

// Register adds a named listener; re-registering the same name is a no-op
// (idempotent across hot restarts).
func (w *Watcher) Register(name string, fn UpdateListener) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.listeners {
		if e.name == name {
			return
		}
	}
	w.listeners = append(w.listeners, listenerEntry{name: name, fn: fn})
}

// Handle dispatches one update batch to every registered listener, in name
// order, serially. Returning an error makes gotd treat the batch as
// unacknowledged and redeliver it, so a listener returning a persistent
// error would spin forever; listeners must be fast and enqueue, and swallow
// their own transient failures.
func (w *Watcher) Handle(ctx context.Context, u tg.UpdatesClass) error {
	w.mu.Lock()
	listeners := make([]listenerEntry, len(w.listeners))
	copy(listeners, w.listeners)
	w.mu.Unlock()

	sort.SliceStable(listeners, func(i, j int) bool { return listeners[i].name < listeners[j].name })
	for _, ln := range listeners {
		if err := ln.fn(ctx, u); err != nil {
			return fmt.Errorf("watcher %s: %w", ln.name, err)
		}
	}
	return nil
}
