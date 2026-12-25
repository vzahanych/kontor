package events

import (
	"context"
	"sync"

	"kontor/runtime/internal/broker"
)

// A partition reads ahead of its events up to this size.
const readAhead = 1 << 20

// partition holds the records of a partition that wait for their turn. One
// goroutine handles them one after the other, so a slow event delays its own
// partition alone.
type partition struct {
	broker.Place
	client  broker.Consumer
	cancel  context.CancelFunc
	done    chan struct{}
	arrived chan struct{}

	mu     sync.Mutex
	queue  []*broker.Record
	size   int
	paused bool
	// next is the offset after the last finished record, and end the one
	// after the last record of the broker.
	next, end int64
}

func sizeOf(record *broker.Record) int {
	size := len(record.Key) + len(record.Value)
	for _, header := range record.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return size
}

// add appends a record that the client has read. The client stops reading
// the partition while too many of them wait.
func (p *partition) add(record *broker.Record, end int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.end == 0 {
		p.next = record.Offset
	}
	p.end = end
	p.queue = append(p.queue, record)
	p.size += sizeOf(record)
	if p.size >= readAhead && !p.paused {
		p.paused = true
		p.client.Pause(p.Place)
	}
	select {
	case p.arrived <- struct{}{}:
	default:
	}
}

func (p *partition) first() *broker.Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return nil
	}
	return p.queue[0]
}

// finish removes the first record. The client confirms it to the broker
// with its next confirmation.
func (p *partition) finish(record *broker.Record) {
	p.client.Finish(record)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue[0] = nil
	p.queue = p.queue[1:]
	p.size -= sizeOf(record)
	p.next = record.Offset + 1
	if p.paused && p.size < readAhead/2 {
		p.paused = false
		p.client.Resume(p.Place)
	}
}

// waiting returns the number of records that the broker holds and that are
// not finished.
func (p *partition) waiting() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return max(p.end-p.next, 0)
}

// run handles the records until ctx ends. handle returns false when it gave
// a record up because ctx has ended.
func (p *partition) run(ctx context.Context, handle func(context.Context, *broker.Record) bool) {
	for ctx.Err() == nil {
		record := p.first()
		if record == nil {
			select {
			case <-ctx.Done():
			case <-p.arrived:
			}
			continue
		}
		if !handle(ctx, record) {
			return
		}
		p.finish(record)
	}
}
