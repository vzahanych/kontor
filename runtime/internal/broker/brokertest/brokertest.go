// Package brokertest holds a simulated broker for the tests of the packages
// that publish and consume. It keeps time with the package time, so it works
// on the simulated clock of testing/synctest, on which the C library of the
// client cannot run.
package brokertest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"sync"
	"time"

	"kontor/runtime/internal/broker"
)

const (
	pollWait        = 100 * time.Millisecond
	confirmInterval = time.Second
	removedInterval = 5 * time.Second
)

// Broker implements broker.Client.
type Broker struct {
	mu        sync.Mutex
	logs      map[broker.Place]*log
	confirmed map[broker.Place]int64
	members   []*consumer
	owners    map[broker.Place]*consumer
	joins     int
	producers int
	refusal   error
	silent    bool
	down      bool
}

type log struct {
	start   int64
	records []*broker.Record
}

func (l *log) end() int64 {
	return l.start + int64(len(l.records))
}

// New returns a broker without topics.
func New() *Broker {
	return &Broker{
		logs:      map[broker.Place]*log{},
		confirmed: map[broker.Place]int64{},
		owners:    map[broker.Place]*consumer{},
	}
}

// CreateTopic creates an empty topic.
func (b *Broker) CreateTopic(topic string, partitions int32) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for number := range partitions {
		b.logs[broker.Place{Topic: topic, Number: number}] = &log{}
	}
}

// Publish appends records to the partitions that they name.
func (b *Broker) Publish(records ...*broker.Record) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, record := range records {
		b.append(record, record.Partition)
	}
}

func (b *Broker) append(record *broker.Record, partition int32) {
	log := b.logs[broker.Place{Topic: record.Topic, Number: partition}]
	record.Partition, record.Offset = partition, log.end()
	stored := *record
	log.records = append(log.records, &stored)
}

// Records returns the records of a topic in the order of each partition.
func (b *Broker) Records(topic string) []*broker.Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	var records []*broker.Record
	for number := int32(0); ; number++ {
		log, ok := b.logs[broker.Place{Topic: topic, Number: number}]
		if !ok {
			return records
		}
		records = append(records, log.records...)
	}
}

// Remove removes the records before an offset.
func (b *Broker) Remove(at broker.Place, offset int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	log := b.logs[at]
	log.records = log.records[offset-log.start:]
	log.start = offset
}

// Confirmed returns the position that the group has confirmed, and -1 for a
// partition without one.
func (b *Broker) Confirmed(at broker.Place) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if offset, ok := b.confirmed[at]; ok {
		return offset
	}
	return -1
}

// Refuse makes the broker refuse every record with err, until err is nil.
func (b *Broker) Refuse(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refusal = err
}

// Silence makes the broker answer no publish.
func (b *Broker) Silence(silent bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.silent = silent
}

// Stop makes the broker answer no request.
func (b *Broker) Stop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = true
}

// Created returns the number of producers and of members that were created.
func (b *Broker) Created() (producers, members int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.producers, b.joins
}

// Address returns the name of the broker in the log lines.
func (b *Broker) Address() string {
	return "broker.test:9093"
}

// answer waits for the end of ctx when the broker is stopped.
func (b *Broker) answer(ctx context.Context) error {
	b.mu.Lock()
	down := b.down
	b.mu.Unlock()
	if down {
		<-ctx.Done()
	}
	return ctx.Err()
}

// Describe implements broker.Client.
func (b *Broker) Describe(ctx context.Context, topics []string) error {
	if err := b.answer(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, topic := range topics {
		if _, ok := b.logs[broker.Place{Topic: topic}]; !ok {
			return fmt.Errorf("brokertest: the topic %s does not exist", topic)
		}
	}
	return nil
}

// Read implements broker.Client.
func (b *Broker) Read(ctx context.Context, _, topic string, position *int64, count int) (records []*broker.Record, start, end int64, err error) {
	if err := b.answer(ctx); err != nil {
		return nil, 0, 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	log := b.logs[broker.Place{Topic: topic}]
	from := log.start
	if position != nil {
		from = *position
	}
	if from < log.start || from >= log.end() {
		return nil, log.start, log.end(), nil
	}
	records = log.records[from-log.start:]
	return slices.Clone(records[:min(count, len(records))]), log.start, log.end(), nil
}

type producer struct {
	broker  *Broker
	waiting []func(error)
	failed  error
}

// Producer implements broker.Client.
func (b *Broker) Producer() (broker.Producer, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.producers++
	return &producer{broker: b}, nil
}

func (p *producer) Produce(record *broker.Record, done func(error)) {
	b := p.broker
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.failed == nil {
		p.failed = b.refusal
	}
	switch {
	case p.failed != nil:
		done(p.failed)
	case b.silent:
		p.waiting = append(p.waiting, done)
	default:
		partitions := uint32(0)
		for at := range b.logs {
			if at.Topic == record.Topic {
				partitions++
			}
		}
		hash := fnv.New32a()
		hash.Write(record.Key)
		b.append(record, int32(hash.Sum32()%partitions))
		done(nil)
	}
}

func (p *producer) Close() {
	for _, done := range p.waiting {
		done(errors.New("brokertest: the producer was closed"))
	}
	p.waiting = nil
}

type consumer struct {
	broker *Broker
	topics []string
	leave  func(places []broker.Place)

	next      map[broker.Place]int64
	paused    map[broker.Place]bool
	marked    map[broker.Place]int64
	confirmed time.Time
	reported  time.Time
}

// Consumer implements broker.Client. All members belong to one group.
func (b *Broker) Consumer(_ string, topics []string, leave func(places []broker.Place)) (broker.Consumer, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.joins++
	c := &consumer{
		broker: b, topics: topics, leave: leave,
		next: map[broker.Place]int64{}, paused: map[broker.Place]bool{}, marked: map[broker.Place]int64{},
		confirmed: time.Now(),
	}
	b.members = append(b.members, c)
	return c, nil
}

// owes returns the partitions that c has and that belong to another member,
// and assigns the free ones that belong to c. The caller holds the lock.
func (c *consumer) owes() []broker.Place {
	b := c.broker
	var owed []broker.Place
	for at, log := range b.logs {
		if !slices.Contains(c.topics, at.Topic) {
			continue
		}
		mine := b.members[int(at.Number)%len(b.members)] == c
		switch owner := b.owners[at]; {
		case owner == c && !mine:
			owed = append(owed, at)
		case owner == nil && mine:
			b.owners[at] = c
			c.next[at] = log.start
			if offset, ok := b.confirmed[at]; ok {
				c.next[at] = offset
			}
		}
	}
	return owed
}

// give calls leave without the lock, as the caller of Poll does.
func (c *consumer) give(places []broker.Place) {
	c.leave(places)
	c.confirm()
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	for _, at := range places {
		delete(c.next, at)
		delete(c.broker.owners, at)
	}
}

func (c *consumer) Poll() (*broker.Record, int64, error) {
	b := c.broker
	b.mu.Lock()
	owed := c.owes()
	b.mu.Unlock()
	if len(owed) > 0 {
		c.give(owed)
	}
	if time.Since(c.confirmed) >= confirmInterval {
		c.confirm()
	}
	record, end, err := c.read()
	if record == nil && err == nil {
		time.Sleep(pollWait)
	}
	return record, end, err
}

func (c *consumer) read() (*broker.Record, int64, error) {
	b := c.broker
	b.mu.Lock()
	defer b.mu.Unlock()
	var removed []broker.Place
	for at, next := range c.next {
		log := b.logs[at]
		switch {
		case next < log.start || next > log.end():
			removed = append(removed, at)
		case next < log.end() && !c.paused[at]:
			c.next[at] = next + 1
			record := *log.records[next-log.start]
			return &record, log.end(), nil
		}
	}
	if len(removed) > 0 && time.Since(c.reported) >= removedInterval {
		c.reported = time.Now()
		return nil, 0, &broker.Removed{Places: removed}
	}
	return nil, 0, nil
}

func (c *consumer) Pause(at broker.Place) {
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	c.paused[at] = true
}

func (c *consumer) Resume(at broker.Place) {
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	delete(c.paused, at)
}

func (c *consumer) Finish(record *broker.Record) {
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	c.marked[broker.Place{Topic: record.Topic, Number: record.Partition}] = record.Offset + 1
}

func (c *consumer) confirm() {
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	maps.Copy(c.broker.confirmed, c.marked)
	clear(c.marked)
	c.confirmed = time.Now()
}

func (c *consumer) Close() {
	c.give(slices.Collect(maps.Keys(c.next)))
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	c.broker.members = slices.DeleteFunc(c.broker.members, func(member *consumer) bool { return member == c })
}
