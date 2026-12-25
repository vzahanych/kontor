package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/inbox"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/broker"
	"kontor/runtime/internal/observe"
	"kontor/runtime/outbox"
)

const (
	attempts    = 5
	longestWait = 10 * time.Second

	releaseInterval = 10 * time.Second
	pruneInterval   = time.Hour
)

// The outcomes of an event, next to the ones of the inbox.
const (
	handled    = "handled"
	refused    = "refused"
	held       = "held"
	ignored    = "ignored"
	unreadable = "unreadable"
)

// lasting is a failure that every further attempt would meet as well.
type lasting struct {
	error
}

// record gives a record of the broker its outcome. It returns false when ctx
// ended before.
func (c *Consumer) record(ctx context.Context, record *broker.Record) bool {
	start := time.Now()
	e := inbox.Event{
		Topic:     record.Topic,
		Partition: record.Partition,
		Offset:    record.Offset,
		Key:       record.Key,
		Payload:   record.Value,
	}
	for _, header := range record.Headers {
		e.Headers = append(e.Headers, outbox.Header{Name: header.Key, Value: header.Value})
	}
	envelope, err := ReadEnvelope(e.Headers)
	if err == nil && len(e.Key) > longestValue {
		err = fmt.Errorf("events: the key has %d bytes", len(e.Key))
	}
	if err != nil {
		return c.reject(ctx, e, err)
	}
	if _, ok := c.handlers[e.Topic][envelope.Type]; !ok {
		c.count(ctx, e.Topic, ignored)
		return true
	}

	e.ID = envelope.ID
	ctx, span := c.tracer.Start(trace.ContextWithRemoteSpanContext(ctx, PublishSpan(e.Headers)), "events.handle",
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(describe(envelope.Tenant, e)...))
	defer span.End()
	outcome, ok := c.handle(ctx, envelope.Tenant, e.Topic, func(ctx context.Context, tx db.Tx) (inbox.Event, inbox.Outcome, error) {
		found, err := c.inbox.Accept(ctx, tx, e)
		return e, found, err
	})
	if !ok {
		return false
	}
	c.count(ctx, e.Topic, outcome)
	c.duration.Record(ctx, time.Since(start).Seconds(), topicOf(e.Topic))
	c.delay.Record(ctx, max(time.Since(envelope.Time), 0).Seconds(), topicOf(e.Topic))
	return true
}

// reject stores a record without a readable envelope. Its tenant is not
// known, so it can neither be entered into the inbox nor hold its key.
func (c *Consumer) reject(ctx context.Context, e inbox.Event, reason error) bool {
	slog.ErrorContext(ctx, "record is no event", "topic", e.Topic, "partition", e.Partition, "offset", e.Offset, "error", reason)
	_, ok := c.store(ctx, e.Topic, db.Shared, func(ctx context.Context, tx db.Tx) (bool, error) {
		return c.inbox.Unreadable(ctx, tx, e, reason.Error())
	})
	if ok {
		c.count(ctx, e.Topic, unreadable)
	}
	return ok
}

// next enters or takes an event in a transaction. The business function is
// called for a fresh one, and no outcome stands for the absence of an event.
type next func(ctx context.Context, tx db.Tx) (inbox.Event, inbox.Outcome, error)

// handle calls the business function of an event until the event has an
// outcome. It returns false when ctx ended before. The stop signal ends the
// waits and never a transaction.
func (c *Consumer) handle(ctx context.Context, tenant, topic string, next next) (outcome string, ok bool) {
	span := trace.SpanFromContext(ctx)
	work := context.WithoutCancel(ctx)
	failures, outages := 0, 0
	var failed inbox.Event
	var cause audit.Cause
	for {
		var e inbox.Event
		var found inbox.Outcome
		called := false
		err := c.pool.Write(work, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
			called = false
			var err error
			if e, found, err = next(ctx, tx); err != nil || found != inbox.Fresh {
				return err
			}
			called = true
			envelope, err := ReadEnvelope(e.Headers)
			if err != nil {
				return lasting{err}
			}
			cause = audit.Cause{Service: envelope.Source, Action: envelope.Type, ID: envelope.ID}
			return c.call(audit.With(ctx, cause), tx, e, envelope.Type)
		})
		if err == nil {
			if found == inbox.Fresh {
				return handled, true
			}
			return string(found), true
		}

		if refusal, ok := errors.AsType[*runtime.Refusal](err); ok {
			return c.settle(ctx, tenant, topic, refused, func(ctx context.Context, tx db.Tx) (bool, error) {
				stored, err := c.inbox.Refuse(ctx, tx, e, attempt.Clean(refusal.Reason))
				if err != nil || !stored {
					return false, err
				}
				// The key is the identifier of the object of the publisher.
				return true, audit.Refused(audit.With(ctx, cause), tx, audit.Object{Type: topic, ID: attempt.Clean(string(e.Key))})
			})
		}

		// An error before the call is no failure of the business function:
		// the next event would meet the same one.
		component := attempt.Outage(err)
		if !called || component != "" {
			component = cmp.Or(component, attempt.Database)
			outages++
			wait := attempt.Wait(outages, longestWait)
			c.failures.Add(ctx, 1, failure(topic, component))
			slog.ErrorContext(ctx, "event waits for a component", "component", component, "tenant", tenant, "topic", topic, "cause", observe.Cause(err), "retry_in", wait)
			if !attempt.Pause(ctx, wait) {
				return "", false
			}
			continue
		}

		// Another replica can finish the held event between two attempts.
		if e.Partition != failed.Partition || e.Offset != failed.Offset {
			failures = 0
		}
		failed, outages = e, 0
		failures++
		c.failures.Add(ctx, 1, failure(topic, "function"))
		slog.ErrorContext(ctx, "business function failed", "tenant", tenant,
			"topic", topic, "partition", e.Partition, "offset", e.Offset, "attempt", failures, "cause", attempt.Kind(err))
		if _, last := errors.AsType[lasting](err); last || failures == attempts {
			span.SetStatus(codes.Error, held)
			return c.settle(ctx, tenant, topic, held, func(ctx context.Context, tx db.Tx) (bool, error) {
				return c.inbox.Hold(ctx, tx, e, attempt.Clean(err.Error()))
			})
		}
		if !attempt.Pause(ctx, attempt.Wait(failures, longestWait)) {
			return "", false
		}
	}
}

// call calls the business function of e, which has the given type.
func (c *Consumer) call(ctx context.Context, tx db.Tx, e inbox.Event, name string) error {
	return attempt.Call(ctx, func() error {
		// A held event can outlive the handler of its type.
		handler, ok := c.handlers[e.Topic][name]
		if !ok {
			return lasting{fmt.Errorf("events: the service has no handler for the type %s", name)}
		}
		return handler.call(ctx, tx, e.Payload)
	})
}

// settle stores the outcome of an event. The event is a repeat when another
// replica gave it an outcome in the meantime.
func (c *Consumer) settle(ctx context.Context, tenant, topic, outcome string, statement func(context.Context, db.Tx) (bool, error)) (string, bool) {
	stored, ok := c.store(ctx, topic, db.Tenant(tenant), statement)
	if ok && !stored {
		outcome = string(inbox.Repeat)
	}
	return outcome, ok
}

// store runs a statement that stores the outcome of an event, until it
// succeeds or ctx ends.
func (c *Consumer) store(ctx context.Context, topic string, scope db.Scope, statement func(context.Context, db.Tx) (bool, error)) (stored, ok bool) {
	for outages := 1; ; outages++ {
		err := c.pool.Write(context.WithoutCancel(ctx), scope, func(ctx context.Context, tx db.Tx) error {
			var err error
			stored, err = statement(ctx, tx)
			return err
		})
		if err == nil {
			return stored, true
		}
		wait := attempt.Wait(outages, longestWait)
		c.failures.Add(ctx, 1, failure(topic, attempt.Database))
		slog.ErrorContext(ctx, "outcome of an event was not stored", "topic", topic, "cause", observe.Cause(err), "retry_in", wait)
		if !attempt.Pause(ctx, wait) {
			return false, false
		}
	}
}

// released returns the released keys. The transaction leaves no span.
func (c *Consumer) released(ctx context.Context) (keys []inbox.Key, err error) {
	err = c.pool.Read(observe.Unsampled(ctx), db.Shared, func(ctx context.Context, tx db.Tx) error {
		keys, err = c.inbox.Released(ctx, tx)
		return err
	})
	return keys, err
}

// release handles the held events of released keys until ctx ends.
func (c *Consumer) release(ctx context.Context) {
	for attempt.Pause(ctx, releaseInterval) {
		keys, err := c.released(context.WithoutCancel(ctx))
		if err != nil {
			slog.ErrorContext(ctx, "read of the released keys failed", "cause", observe.Cause(err))
			continue
		}
		for _, key := range keys {
			for ctx.Err() == nil && c.take(ctx, key) {
			}
		}
	}
}

// take handles the first held event of a key. It returns false when the key
// has none or is held again.
func (c *Consumer) take(ctx context.Context, key inbox.Key) bool {
	ctx, span := c.tracer.Start(ctx, "events.release", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithNewRoot())
	defer span.End()
	outcome, ok := c.handle(ctx, key.Tenant, key.Topic, func(ctx context.Context, tx db.Tx) (inbox.Event, inbox.Outcome, error) {
		e, found, err := c.inbox.Take(ctx, tx, key.Topic, key.Key)
		if err != nil || !found {
			return e, "", err
		}
		span.SetAttributes(describe(key.Tenant, e)...)
		span.AddLink(trace.Link{SpanContext: PublishSpan(e.Headers)})
		return e, inbox.Fresh, nil
	})
	if !ok || outcome == "" {
		return false
	}
	c.count(ctx, key.Topic, outcome)
	return outcome != held
}

// prune removes the old entries of the inbox until ctx ends. The first run
// comes at a random time, so that the replicas do not prune together.
func (c *Consumer) prune(ctx context.Context) {
	for wait := rand.N(pruneInterval); attempt.Pause(ctx, wait); wait = pruneInterval {
		if _, err := c.inbox.Prune(observe.Unsampled(ctx), c.pool, c.entryAge); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "removal of old inbox entries failed", "cause", observe.Cause(err))
		}
	}
}

func describe(tenant string, e inbox.Event) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.destination.name", e.Topic),
		attribute.Int("messaging.destination.partition.id", int(e.Partition)),
		attribute.Int64("messaging.kafka.offset", e.Offset),
		attribute.String("kontor.tenant", tenant),
		attribute.String("kontor.event.id", e.ID),
	}
}
