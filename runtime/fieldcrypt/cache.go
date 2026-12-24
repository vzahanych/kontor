package fieldcrypt

import (
	"container/list"
	"context"
	"sync"
	"time"
)

const (
	lifetime  = 5 * time.Minute
	cacheSize = 10_000
)

// cache keeps data keys for their lifetime. When it is full, it drops the key
// that was not used for the longest time.
type cache[K comparable] struct {
	mu      sync.Mutex
	entries map[K]*list.Element
	used    *list.List
}

type entry[K comparable] struct {
	key K
	// done is closed when data and err are set.
	done chan struct{}
	data *dataKey
	err  error
	// expiry removes the entry. A dropped entry stops it, because it would
	// keep the data key in memory.
	expiry *time.Timer
}

func newCache[K comparable]() *cache[K] {
	return &cache[K]{entries: map[K]*list.Element{}, used: list.New()}
}

// get returns the data key for key. One caller fetches a missing one, and the
// others wait for its result. The fetch does not end with the context of its
// caller, because the others wait for it as well.
func (c *cache[K]) get(ctx context.Context, key K, fetch func(context.Context) (*dataKey, error)) (*dataKey, error) {
	c.mu.Lock()
	element, ok := c.entries[key]
	if ok {
		c.used.MoveToFront(element)
	} else {
		element = c.add(&entry[K]{key: key, done: make(chan struct{})})
		go c.fill(context.WithoutCancel(ctx), element, fetch)
	}
	c.mu.Unlock()

	e := element.Value.(*entry[K])
	select {
	case <-e.done:
		return e.data, e.err
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func (c *cache[K]) fill(ctx context.Context, element *list.Element, fetch func(context.Context) (*dataKey, error)) {
	e := element.Value.(*entry[K])
	e.data, e.err = fetch(ctx)
	close(e.done)
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.err != nil {
		c.drop(element)
	} else if c.entries[e.key] == element {
		c.expire(element)
	}
}

// put adds a data key that Vault has just created, so the cache cannot have it
// yet.
func (c *cache[K]) put(key K, data *dataKey) {
	done := make(chan struct{})
	close(done)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(c.add(&entry[K]{key: key, done: done, data: data}))
}

// add needs the lock of the cache.
func (c *cache[K]) add(e *entry[K]) *list.Element {
	element := c.used.PushFront(e)
	c.entries[e.key] = element
	if c.used.Len() > cacheSize {
		c.drop(c.used.Back())
	}
	return element
}

// expire needs the lock of the cache.
func (c *cache[K]) expire(element *list.Element) {
	element.Value.(*entry[K]).expiry = time.AfterFunc(lifetime, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.drop(element)
	})
}

// drop needs the lock of the cache. The element can be gone already, and its
// key can have a newer one.
func (c *cache[K]) drop(element *list.Element) {
	e := element.Value.(*entry[K])
	if c.entries[e.key] != element {
		return
	}
	delete(c.entries, e.key)
	c.used.Remove(element)
	if e.expiry != nil {
		e.expiry.Stop()
	}
}
