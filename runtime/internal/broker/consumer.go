package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	pollWait        = 100 * time.Millisecond
	confirmInterval = time.Second
	assignWait      = time.Second

	removedInterval = 5 * time.Second

	// Close keeps this part of its time for leaving the group.
	leaveWait = 2 * time.Second

	// The broker gives a partition to another member after this time even
	// when this one has not finished its event, whose transaction ends
	// within 35 seconds.
	moveLimit = time.Minute

	// The client holds records up to this size besides the ones that Poll
	// has returned.
	readAheadKiB = 1024
)

type consumer struct {
	client *kafka.Consumer
	leave  func(places []Place)
	served sync.WaitGroup
	// next holds the position of the next record of each partition of this
	// member. Only the goroutine that calls Poll uses it.
	next map[Place]kafka.Offset
	// removed holds the partitions whose next record is gone, and reported
	// the time of their last report.
	removed  map[Place]bool
	reported time.Time

	mu sync.Mutex
	// marked holds the positions that the broker has not confirmed yet.
	marked map[Place]kafka.Offset
}

func (c *connection) Consumer(group string, topics []string, leave func(places []Place)) (Consumer, error) {
	config, err := c.config(kafka.ConfigMap{
		"group.id":                      group,
		"partition.assignment.strategy": "cooperative-sticky",
		// The broker takes the limit of a move from this setting.
		"max.poll.interval.ms": int(moveLimit.Milliseconds()),
		// The client confirms the records that Finish has marked.
		"enable.auto.commit":       true,
		"enable.auto.offset.store": false,
		"auto.commit.interval.ms":  int(confirmInterval.Milliseconds()),
		// The client would go on with another record when the next one has
		// been removed.
		"auto.offset.reset":          "error",
		"check.crcs":                 true,
		"queued.max.messages.kbytes": readAheadKiB,
	})
	if err != nil {
		return nil, err
	}
	client, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, fmt.Errorf("broker: %w", err)
	}
	m := &consumer{client: client, leave: leave, next: map[Place]kafka.Offset{}, removed: map[Place]bool{}, marked: map[Place]kafka.Offset{}}
	m.served.Go(func() { report(client.Logs()) })
	if err := client.SubscribeTopics(topics, m.move); err != nil {
		m.Close()
		return nil, fmt.Errorf("broker: %w", err)
	}
	return m, nil
}

// move changes the partitions of this member. Poll calls it.
func (c *consumer) move(client *kafka.Consumer, event kafka.Event) error {
	var err error
	switch event := event.(type) {
	case kafka.AssignedPartitions:
		assigned := c.positions(event.Partitions)
		for _, p := range assigned {
			c.next[placeOf(p)] = p.Offset
		}
		err = client.IncrementalAssign(assigned)
	case kafka.RevokedPartitions:
		places := make([]Place, len(event.Partitions))
		for i, p := range event.Partitions {
			places[i] = placeOf(p)
			delete(c.next, places[i])
			delete(c.removed, places[i])
		}
		c.leave(places)
		err = client.IncrementalUnassign(event.Partitions)
		c.mu.Lock()
		for _, at := range places {
			delete(c.marked, at)
		}
		c.mu.Unlock()
	}
	if err != nil {
		slog.Error("partitions of the group were not changed", "error", err)
	}
	return err
}

// positions returns the partitions with the positions that the group has
// confirmed. A partition without one begins at the oldest record, because a
// service that reads a topic for the first time handles every event that the
// broker still has.
func (c *consumer) positions(partitions []kafka.TopicPartition) []kafka.TopicPartition {
	for {
		confirmed, err := c.client.Committed(partitions, int(requestLimit.Milliseconds()))
		if err == nil {
			for i := range confirmed {
				if confirmed[i].Offset == kafka.OffsetInvalid {
					confirmed[i].Offset = kafka.OffsetBeginning
				}
			}
			return confirmed
		}
		// A move has no way to fail. The broker gives the partitions to
		// another member when this one does not finish in time.
		slog.Error("read of the confirmed positions failed", "error", err, "retry_in", assignWait)
		time.Sleep(assignWait)
	}
}

func placeOf(p kafka.TopicPartition) Place {
	return Place{*p.Topic, p.Partition}
}

func (c *consumer) Poll() (record *Record, end int64, err error) {
	if len(c.removed) > 0 && time.Since(c.reported) >= removedInterval {
		c.reported = time.Now()
		return nil, 0, &Removed{slices.Collect(maps.Keys(c.removed))}
	}
	switch event := c.client.Poll(int(pollWait.Milliseconds())).(type) {
	case *kafka.Message:
		if event.TopicPartition.Error != nil {
			return nil, 0, event.TopicPartition.Error
		}
		record := recordOf(event)
		at := Place{record.Topic, record.Partition}
		c.next[at] = event.TopicPartition.Offset + 1
		_, end, err := c.client.GetWatermarkOffsets(at.Topic, at.Number)
		if err != nil {
			return nil, 0, err
		}
		return record, end, nil
	case kafka.OffsetsCommitted:
		if event.Error != nil {
			if !without(event.Error) {
				slog.Warn("confirmation to the broker failed", "error", event.Error)
			}
			return nil, 0, nil
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, p := range event.Offsets {
			if at := placeOf(p); p.Error == nil && c.marked[at] == p.Offset {
				delete(c.marked, at)
			}
		}
	case kafka.Error:
		if event.IsFatal() {
			return nil, 0, fmt.Errorf("%w: %w", ErrEnded, event)
		}
		if event.Code() != kafka.ErrAutoOffsetReset {
			return nil, 0, event
		}
		return nil, 0, c.findRemoved()
	}
	return nil, 0, nil
}

// findRemoved looks for the partitions whose next record the broker does not
// hold, because the event of the client names none.
func (c *consumer) findRemoved() error {
	for at, next := range c.next {
		if next < 0 {
			continue
		}
		start, end, err := c.client.QueryWatermarkOffsets(at.Topic, at.Number, int(requestLimit.Milliseconds()))
		if err != nil {
			return err
		}
		if int64(next) < start || int64(next) > end {
			c.removed[at] = true
		}
	}
	return nil
}

func recordOf(message *kafka.Message) *Record {
	record := &Record{
		Topic:     *message.TopicPartition.Topic,
		Partition: message.TopicPartition.Partition,
		Offset:    int64(message.TopicPartition.Offset),
		Key:       message.Key,
		Value:     message.Value,
	}
	for _, header := range message.Headers {
		record.Headers = append(record.Headers, Header(header))
	}
	return record
}

func (c *consumer) Pause(at Place) {
	if err := c.client.Pause([]kafka.TopicPartition{{Topic: &at.Topic, Partition: at.Number}}); err != nil {
		slog.Error("partition was not paused", "topic", at.Topic, "partition", at.Number, "error", err)
	}
}

func (c *consumer) Resume(at Place) {
	if err := c.client.Resume([]kafka.TopicPartition{{Topic: &at.Topic, Partition: at.Number}}); err != nil {
		slog.Error("partition was not resumed", "topic", at.Topic, "partition", at.Number, "error", err)
	}
}

func (c *consumer) Finish(record *Record) {
	_, err := c.client.StoreOffsets([]kafka.TopicPartition{{
		Topic: &record.Topic, Partition: record.Partition, Offset: kafka.Offset(record.Offset + 1),
	}})
	if err != nil {
		slog.Error("record was not marked", "topic", record.Topic, "partition", record.Partition, "error", err)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.marked[Place{record.Topic, record.Partition}] = kafka.Offset(record.Offset + 1)
}

// without returns true for the error of a confirmation that has nothing to
// confirm.
func without(err error) bool {
	answer, ok := errors.AsType[kafka.Error](err)
	return ok && answer.Code() == kafka.ErrNoOffset
}

func (c *consumer) Close() {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.settle(time.Now().Add(requestLimit - leaveWait))
		if err := c.client.Close(); err != nil {
			slog.Warn("client of the broker was not closed", "error", err)
		}
		c.served.Wait()
	}()
	select {
	case <-closed:
	case <-time.After(requestLimit):
		// Without an answer the client waits until its session has expired.
		slog.Warn("client of the broker has not left its group in time")
	}
}

// settle runs the client until the broker has confirmed every marked record.
// The client sends no confirmation while its group moves partitions, and the
// broker refuses one that is sent then, so closing the client would lose the
// marks. The records that arrive meanwhile go to the next member.
func (c *consumer) settle(deadline time.Time) {
	for c.unconfirmed() && time.Now().Before(deadline) {
		if _, _, err := c.Poll(); err != nil {
			slog.Warn("client of the broker reported an error", "error", err)
			if errors.Is(err, ErrEnded) {
				return
			}
		}
	}
}

func (c *consumer) unconfirmed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.marked) > 0
}

func (c *connection) Read(ctx context.Context, group, topic string, position *int64, count int) (records []*Record, start, end int64, err error) {
	config, err := c.config(kafka.ConfigMap{
		"group.id":           group,
		"enable.auto.commit": false,
		"auto.offset.reset":  "error",
		"check.crcs":         true,
	})
	if err != nil {
		return nil, 0, 0, err
	}
	client, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("broker: %w", err)
	}
	var served sync.WaitGroup
	served.Go(func() { report(client.Logs()) })
	defer served.Wait()
	defer client.Close()

	if start, end, err = client.QueryWatermarkOffsets(topic, 0, remaining(ctx)); err != nil {
		return nil, 0, 0, err
	}
	from := start
	if position != nil {
		from = *position
	}
	if from < start || from >= end {
		return nil, start, end, nil
	}
	if err := client.Assign([]kafka.TopicPartition{{Topic: &topic, Partition: 0, Offset: kafka.Offset(from)}}); err != nil {
		return nil, 0, 0, err
	}
	wanted := int(min(end-from, int64(count)))
	for len(records) < wanted {
		if err := ctx.Err(); err != nil {
			// A slow broker lets the caller use what has arrived.
			if len(records) > 0 {
				break
			}
			return nil, 0, 0, err
		}
		switch event := client.Poll(int(pollWait.Milliseconds())).(type) {
		case *kafka.Message:
			if event.TopicPartition.Error != nil {
				return nil, 0, 0, event.TopicPartition.Error
			}
			records = append(records, recordOf(event))
		case kafka.Error:
			// The client goes on by itself after every other error.
			if event.IsFatal() || event.Code() == kafka.ErrAutoOffsetReset {
				return nil, 0, 0, event
			}
			slog.Warn("client of the broker reported an error", "error", event)
		}
	}
	return records, start, end, nil
}
