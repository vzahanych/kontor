package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/inbox"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/broker"
	"kontor/runtime/internal/observe"
)

const (
	scope = "kontor/runtime/events"

	readWait = time.Second
)

// Handler is the business function of one type of event.
type Handler struct {
	name string
	call func(ctx context.Context, tx db.Tx, payload []byte) error
}

// Handle returns the handler that calls fn for the events of the type M.
func Handle[M proto.Message](fn func(ctx context.Context, tx db.Tx, event M) error) Handler {
	var none M
	message := none.ProtoReflect()
	name := string(message.Descriptor().FullName())
	return Handler{name: name, call: func(ctx context.Context, tx db.Tx, payload []byte) error {
		event := message.New().Interface().(M)
		if err := proto.Unmarshal(payload, event); err != nil {
			return lasting{fmt.Errorf("events: the payload is no %s: %w", name, err)}
		}
		return fn(ctx, tx, event)
	}}
}

// Config names the service, whose name is the one of the consumer group, and
// the handlers of each topic that it reads. An event of a type without a
// handler is passed over. EntryAge is the age at which an entry of the inbox
// is removed, which has to exceed the time for which the broker keeps a
// record. An empty file name stands for the place of the settings file in a
// pod.
type Config struct {
	Service         string
	Topics          map[string][]Handler
	EntryAge        time.Duration
	EnvironmentFile string
}

// Consumer reads the topics of a service and calls the business function of
// each event.
type Consumer struct {
	pool     *db.Pool
	inbox    *inbox.Inbox
	client   broker.Client
	service  string
	topics   []string
	handlers map[string]map[string]Handler
	entryAge time.Duration

	// mu guards the map.
	mu         sync.Mutex
	partitions map[broker.Place]*partition

	tracer   trace.Tracer
	handled  metric.Int64Counter
	failures metric.Int64Counter
	duration metric.Float64Histogram
	delay    metric.Float64Histogram
	observed metric.Registration
}

// Open returns when the broker has described every topic and the database
// has answered a read of the inbox. It repeats a failed attempt until ctx
// ends.
func Open(ctx context.Context, id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Consumer, error) {
	client, err := broker.Connect(id, cfg.EnvironmentFile)
	if err != nil {
		return nil, err
	}
	return open(ctx, client, pool, in, cfg)
}

func open(ctx context.Context, client broker.Client, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Consumer, error) {
	if cfg.Service == "" || cfg.EntryAge <= 0 || len(cfg.Topics) == 0 {
		return nil, errors.New("events: the configuration names no service, no age of an entry or no topic")
	}
	c := &Consumer{
		pool:       pool,
		inbox:      in,
		client:     client,
		service:    cfg.Service,
		handlers:   map[string]map[string]Handler{},
		entryAge:   cfg.EntryAge,
		partitions: map[broker.Place]*partition{},
		tracer:     otel.Tracer(scope),
	}
	for topic, handlers := range cfg.Topics {
		if topic == "" || len(handlers) == 0 {
			return nil, fmt.Errorf("events: the topic %q has no name or no handler", topic)
		}
		c.handlers[topic] = map[string]Handler{}
		for _, handler := range handlers {
			if _, ok := c.handlers[topic][handler.name]; ok {
				return nil, fmt.Errorf("events: the topic %s has two handlers for the type %s", topic, handler.name)
			}
			c.handlers[topic][handler.name] = handler
		}
	}
	c.topics = slices.Sorted(maps.Keys(c.handlers))
	// Describe joins no group, so the process receives no partition before
	// it runs.
	err := attempt.Await(ctx, "consumer", func(ctx context.Context) error {
		if err := client.Describe(ctx, c.topics); err != nil {
			return err
		}
		_, err := c.released(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := c.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "connected to the broker", "broker", client.Address(), "topics", c.topics)
	return c, nil
}

// Run handles the events of the topics until ctx ends. It returns when the
// events in hand are finished and confirmed to the broker.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.observed.Unregister()
	ctx, cancel := context.WithCancel(ctx)
	var tasks sync.WaitGroup
	tasks.Go(func() { c.release(ctx) })
	tasks.Go(func() { c.prune(ctx) })
	defer tasks.Wait()
	defer cancel()
	for ctx.Err() == nil {
		if err := c.serve(ctx); err != nil {
			return err
		}
	}
	return nil
}

// serve handles events as one member of the group, until ctx ends or the
// member has to be replaced.
func (c *Consumer) serve(ctx context.Context) error {
	var member broker.Consumer
	member, err := c.client.Consumer(c.service, c.topics, func(places []broker.Place) { c.stop(member, places) })
	if err != nil {
		return err
	}
	defer member.Close()
	for expires := broker.Expiry(); ctx.Err() == nil && time.Now().Before(expires); {
		if err := c.poll(ctx, member); errors.Is(err, broker.ErrEnded) {
			break
		}
	}
	c.stop(member, c.assigned())
	return nil
}

// poll hands the next record of the client to its partition.
func (c *Consumer) poll(ctx context.Context, member broker.Consumer) error {
	record, end, err := member.Poll()
	if record != nil {
		c.partition(ctx, member, broker.Place{Topic: record.Topic, Number: record.Partition}).add(record, end)
	}
	if removed, ok := errors.AsType[*broker.Removed](err); ok {
		for _, at := range removed.Places {
			c.failures.Add(ctx, 1, failure(at.Topic, "read"))
			slog.ErrorContext(ctx, "next event of a partition was removed", "topic", at.Topic, "partition", at.Number)
		}
	} else if err != nil {
		// The error belongs to no single topic.
		c.failures.Add(ctx, 1, metric.WithAttributes(attribute.String("cause", "read")))
		slog.ErrorContext(ctx, "read of the topics failed", "error", observe.Cause(err))
		attempt.Pause(ctx, readWait)
	}
	return err
}

// partition returns the partition at a place and starts it at its first
// record.
func (c *Consumer) partition(ctx context.Context, member broker.Consumer, at broker.Place) *partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.partitions[at]
	if !ok {
		ctx, cancel := context.WithCancel(ctx)
		p = &partition{Place: at, client: member, cancel: cancel, done: make(chan struct{}), arrived: make(chan struct{}, 1)}
		c.partitions[at] = p
		go func() {
			defer close(p.done)
			p.run(ctx, c.record)
		}()
	}
	return p
}

func (c *Consumer) assigned() []broker.Place {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Collect(maps.Keys(c.partitions))
}

// stop ends the work of a member on the partitions and returns when their
// events in hand are finished. A member that leaves slowly calls it when the
// next one has begun.
func (c *Consumer) stop(member broker.Consumer, places []broker.Place) {
	var stopped []*partition
	c.mu.Lock()
	for _, at := range places {
		if p, ok := c.partitions[at]; ok && p.client == member {
			p.cancel()
			stopped = append(stopped, p)
			delete(c.partitions, at)
		}
	}
	c.mu.Unlock()
	for _, p := range stopped {
		<-p.done
		// The client keeps the pause of a partition that it gives away.
		member.Resume(p.Place)
	}
}
