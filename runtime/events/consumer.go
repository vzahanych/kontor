package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel"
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

	confirmInterval = time.Second
	confirmLimit    = 5 * time.Second
	// The broker gives a partition to another replica after this time even
	// when this one has not finished its event, whose transaction ends
	// within 35 seconds.
	moveLimit = time.Minute
	readWait  = time.Second

	connectionAge       = time.Hour
	connectionAgeSpread = 6 * time.Minute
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
	handlers map[string]map[string]Handler
	entryAge time.Duration
	options  []kgo.Opt

	// mu guards the map. Only the goroutine of Run and the callbacks of the
	// client change it, and the client never runs them at the same time.
	mu         sync.Mutex
	partitions map[place]*partition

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
	return open(ctx, id, pool, in, cfg, new(net.Dialer).DialContext)
}

func open(ctx context.Context, id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config, connect broker.DialFunc) (*Consumer, error) {
	if cfg.Service == "" || cfg.EntryAge <= 0 || len(cfg.Topics) == 0 {
		return nil, errors.New("events: the configuration names no service, no age of an entry or no topic")
	}
	c := &Consumer{
		pool:       pool,
		inbox:      in,
		handlers:   map[string]map[string]Handler{},
		entryAge:   cfg.EntryAge,
		partitions: map[place]*partition{},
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
	seed, err := broker.Address(cfg.EnvironmentFile)
	if err != nil {
		return nil, err
	}
	topics := slices.Sorted(maps.Keys(c.handlers))
	connection := []kgo.Opt{kgo.SeedBrokers(seed), kgo.Dialer(aging(broker.Dialer(id, connect))), kgo.DisableClientMetrics()}

	// The client of the check is no member of the group, so the process
	// receives no partition before it runs.
	checker, err := kgo.NewClient(connection...)
	if err != nil {
		return nil, fmt.Errorf("events: %w", err)
	}
	defer checker.Close()
	err = attempt.Await(ctx, "consumer", func(ctx context.Context) error {
		if err := broker.Describe(ctx, checker, topics); err != nil {
			return err
		}
		_, err := c.released(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}

	c.options = append(connection,
		kgo.ConsumerGroup(cfg.Service),
		kgo.ConsumeTopics(topics...),
		// A service that reads a topic for the first time handles every
		// event that the broker still has.
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		// The broker has removed the next event before it was handled. The
		// client would go on with a later one.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.RebalanceTimeout(moveLimit),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.lost),
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(confirmInterval),
		kgo.AutoCommitCallback(unconfirmed),
	)
	if err := c.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "connected to the broker", "broker", seed, "topics", topics)
	return c, nil
}

// aging returns a function that opens a connection which ends at its first
// request after its age. A connection that stays open is not authenticated
// again, and the client sends a request again whose connection has ended.
func aging(dial broker.DialFunc) broker.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &agingConn{conn, time.Now().Add(connectionAge + rand.N(connectionAgeSpread))}, nil
	}
}

type agingConn struct {
	net.Conn
	expires time.Time
}

func (c *agingConn) Write(data []byte) (int, error) {
	if !time.Now().Before(c.expires) {
		c.Close()
		return 0, net.ErrClosed
	}
	return c.Conn.Write(data)
}

// Run handles the events of the topics until ctx ends. It returns when the
// events in hand are finished and confirmed to the broker.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.observed.Unregister()
	client, err := kgo.NewClient(c.options...)
	if err != nil {
		return fmt.Errorf("events: %w", err)
	}

	var tasks sync.WaitGroup
	tasks.Go(func() { c.release(ctx) })
	tasks.Go(func() { c.prune(ctx) })
	for c.poll(ctx, client) {
	}
	// The last poll keeps the client from giving a partition away, so no
	// callback runs until the client is closed.
	c.stop(client, c.assigned())
	c.confirm(context.WithoutCancel(ctx), client)
	client.CloseAllowingRebalance()
	tasks.Wait()
	return nil
}

// poll hands the records that the client has read to their partitions. It
// returns false when ctx has ended.
func (c *Consumer) poll(ctx context.Context, client *kgo.Client) bool {
	fetches := client.PollFetches(ctx)
	if ctx.Err() != nil {
		return false
	}
	fetches.EachPartition(func(read kgo.FetchTopicPartition) {
		if len(read.Records) > 0 {
			c.partition(ctx, client, place{read.Topic, read.Partition}).add(read.Records, read.HighWatermark)
		}
	})
	failed := false
	fetches.EachError(func(topic string, number int32, err error) {
		failed = true
		c.failures.Add(ctx, 1, failure(topic, "read"))
		slog.ErrorContext(ctx, "read of a partition failed", "topic", topic, "partition", number, "error", observe.Cause(err))
	})
	client.AllowRebalance()
	if failed {
		attempt.Pause(ctx, readWait)
	}
	return true
}

// partition returns the partition at a place and starts it at its first
// records.
func (c *Consumer) partition(ctx context.Context, client *kgo.Client, at place) *partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.partitions[at]
	if !ok {
		ctx, cancel := context.WithCancel(ctx)
		p = &partition{place: at, client: client, cancel: cancel, done: make(chan struct{}), arrived: make(chan struct{}, 1)}
		c.partitions[at] = p
		go func() {
			defer close(p.done)
			p.run(ctx, c.record)
		}()
	}
	return p
}

func (c *Consumer) assigned() []place {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Collect(maps.Keys(c.partitions))
}

// stop ends the work on the partitions and returns when their events in
// hand are finished.
func (c *Consumer) stop(client *kgo.Client, places []place) {
	var stopped []*partition
	c.mu.Lock()
	for _, at := range places {
		if p, ok := c.partitions[at]; ok {
			p.cancel()
			stopped = append(stopped, p)
			delete(c.partitions, at)
		}
	}
	c.mu.Unlock()
	for _, p := range stopped {
		<-p.done
		// The client keeps the pause of a partition that it gives away.
		client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.number}})
	}
}

// revoked runs before another replica receives the partitions, so the
// events that this one has finished are confirmed for it.
func (c *Consumer) revoked(ctx context.Context, client *kgo.Client, partitions map[string][]int32) {
	c.stop(client, placesOf(partitions))
	c.confirm(ctx, client)
}

// lost runs when the group has removed this replica. The broker accepts no
// confirmation from it any more.
func (c *Consumer) lost(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
	c.stop(client, placesOf(partitions))
}

func placesOf(partitions map[string][]int32) []place {
	var places []place
	for topic, numbers := range partitions {
		for _, number := range numbers {
			places = append(places, place{topic, number})
		}
	}
	return places
}

func (c *Consumer) confirm(ctx context.Context, client *kgo.Client) {
	ctx, cancel := context.WithTimeout(ctx, confirmLimit)
	defer cancel()
	if err := client.CommitMarkedOffsets(ctx); err != nil {
		slog.WarnContext(ctx, "confirmation to the broker failed", "error", observe.Cause(err))
	}
}

func unconfirmed(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
	if response != nil {
		for _, topic := range response.Topics {
			for _, partition := range topic.Partitions {
				err = cmp.Or(err, kerr.ErrorForCode(partition.ErrorCode))
			}
		}
	}
	if err != nil {
		slog.Warn("confirmation to the broker failed", "error", observe.Cause(err))
	}
}
