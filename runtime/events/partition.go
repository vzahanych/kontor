package events

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A partition reads ahead of its events up to this size.
const readAhead = 1 << 20

type place struct {
	topic  string
	number int32
}

// partition holds the records of a partition that wait for their turn. One
// goroutine handles them one after the other, so a slow event delays its own
// partition alone.
type partition struct {
	place
	client  *kgo.Client
	cancel  context.CancelFunc
	done    chan struct{}
	arrived chan struct{}

	mu     sync.Mutex
	queue  []*kgo.Record
	size   int
	paused bool
	// next is the offset after the last finished record, and end the one
	// after the last record of the broker.
	next, end int64
}

func sizeOf(record *kgo.Record) int {
	size := len(record.Key) + len(record.Value)
	for _, header := range record.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return size
}

// add appends records that the client has read. The client stops reading
// the partition while too many of them wait.
func (p *partition) add(records []*kgo.Record, end int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.end == 0 {
		p.next = records[0].Offset
	}
	p.end = end
	p.queue = append(p.queue, records...)
	for _, record := range records {
		p.size += sizeOf(record)
	}
	if p.size >= readAhead && !p.paused {
		p.paused = true
		p.client.PauseFetchPartitions(map[string][]int32{p.topic: {p.number}})
	}
	select {
	case p.arrived <- struct{}{}:
	default:
	}
}

func (p *partition) first() *kgo.Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return nil
	}
	return p.queue[0]
}

// finish removes the first record. The client confirms it to the broker
// with its next confirmation.
func (p *partition) finish(record *kgo.Record) {
	p.client.MarkCommitRecords(record)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue[0] = nil
	p.queue = p.queue[1:]
	p.size -= sizeOf(record)
	p.next = record.Offset + 1
	if p.paused && p.size < readAhead/2 {
		p.paused = false
		p.client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.number}})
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
func (p *partition) run(ctx context.Context, handle func(context.Context, *kgo.Record) bool) {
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
