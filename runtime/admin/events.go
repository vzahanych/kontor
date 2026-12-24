package admin

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"google.golang.org/protobuf/encoding/protojson"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/events"
	"kontor/runtime/inbox"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/classified"
)

const longestGrounds = 1000

// entry describes a stored event. The fields from State on depend on the
// table that holds it, and the content belongs to the answer for one event.
type entry struct {
	Event  string    `json:"event"`
	ID     string    `json:"id"`
	Type   string    `json:"type"`
	Source string    `json:"source"`
	Time   time.Time `json:"time"`
	Trace  string    `json:"trace,omitzero"`
	Key    string    `json:"key"`

	State       string    `json:"state,omitzero"`
	Reason      string    `json:"reason,omitzero"`
	HeldAt      time.Time `json:"held_at,omitzero"`
	RefusedAt   time.Time `json:"refused_at,omitzero"`
	DiscardedAt time.Time `json:"discarded_at,omitzero"`
	Waiting     int64     `json:"waiting,omitzero"`
	Discard     *discard  `json:"discard,omitzero"`

	Content      jsontext.Value `json:"content,omitzero"`
	ContentError string         `json:"content_error,omitzero"`
}

type discard struct {
	ID          string    `json:"id,omitzero"`
	Grounds     string    `json:"grounds"`
	RequestedBy string    `json:"requested_by"`
	RequestedAt time.Time `json:"requested_at"`
	ApprovedBy  string    `json:"approved_by,omitzero"`
}

func placeOf(e inbox.Event) string {
	return fmt.Sprint(e.Topic, "/", e.Partition, "/", e.Offset)
}

// describe fills in the fields that every stored event has.
func (d *entry) describe(e inbox.Event) error {
	envelope, err := events.ReadEnvelope(e.Headers)
	if err != nil {
		return err
	}
	d.Event, d.ID, d.Key = placeOf(e), e.ID, strings.ToValidUTF8(string(e.Key), "\uFFFD")
	d.Type, d.Source, d.Time = envelope.Type, envelope.Source, envelope.Time.UTC()
	if span := events.PublishSpan(e.Headers); span.HasTraceID() {
		d.Trace = span.TraceID().String()
	}
	return nil
}

type page struct {
	Entries []entry `json:"entries"`
	// Next is the parameter after of the next page.
	Next string `json:"next,omitzero"`
}

func (s *Server) held(ctx context.Context, r *request) (any, error) {
	return list(ctx, s, r, s.inbox.ListHeld, func(h inbox.Held) (inbox.Event, time.Time, entry) {
		d := entry{State: "held", Reason: h.Reason, HeldAt: h.Time.UTC(), Waiting: h.Waiting}
		if h.Released {
			d.State = "released"
		}
		if q := h.Request; q != nil {
			d.Discard = &discard{ID: q.ID.String(), Grounds: q.Grounds, RequestedBy: q.Person, RequestedAt: q.Time.UTC()}
		}
		return h.Event, h.Time, d
	})
}

func (s *Server) refused(ctx context.Context, r *request) (any, error) {
	return list(ctx, s, r, s.inbox.ListRefused, func(f inbox.Refused) (inbox.Event, time.Time, entry) {
		return f.Event, f.Time, entry{Reason: f.Reason, RefusedAt: f.Time.UTC()}
	})
}

func (s *Server) discarded(ctx context.Context, r *request) (any, error) {
	return list(ctx, s, r, s.inbox.ListDiscarded, func(d inbox.Discarded) (inbox.Event, time.Time, entry) {
		q := d.Request
		return d.Event, d.Time, entry{Reason: d.Reason, DiscardedAt: d.Time.UTC(), Discard: &discard{
			Grounds: q.Grounds, RequestedBy: q.Person, RequestedAt: q.Time.UTC(), ApprovedBy: d.ApprovedBy,
		}}
	})
}

// list answers with a page of a list. The function split returns the event of
// a row, the time by which the list is ordered and the fields that belong to
// the table.
func list[T any](ctx context.Context, s *Server, r *request,
	read func(context.Context, db.Tx, inbox.Page) ([]T, error), split func(T) (inbox.Event, time.Time, entry),
) (any, error) {
	after, err := pageOf(r.http.URL)
	if err != nil {
		return nil, err
	}
	var rows []T
	err = r.transact(ctx, s.pool.Read, func(ctx context.Context, tx db.Tx) (err error) {
		rows, err = read(ctx, tx, after)
		return err
	})
	if err != nil {
		return nil, err
	}
	answer := page{Entries: make([]entry, len(rows))}
	for i, row := range rows {
		event, at, d := split(row)
		if err := d.describe(event); err != nil {
			return nil, err
		}
		answer.Entries[i] = d
		if i == inbox.PageSize-1 {
			answer.Next = at.UTC().Format(time.RFC3339Nano) + "/" + placeOf(event)
		}
	}
	return answer, nil
}

// pageOf reads the parameter after, which holds the time and the place of the
// last entry of the page before.
func pageOf(address *url.URL) (inbox.Page, error) {
	wrong := &fault{http.StatusBadRequest, "The parameter after is not the value of a page."}
	values, err := url.ParseQuery(address.RawQuery)
	if err != nil {
		return inbox.Page{}, wrong
	}
	if !values.Has("after") {
		return inbox.Page{}, nil
	}
	parts := strings.Split(values.Get("after"), "/")
	if len(values["after"]) != 1 || len(parts) != 4 {
		return inbox.Page{}, wrong
	}
	at, err := time.Parse(time.RFC3339, parts[0])
	if err != nil {
		return inbox.Page{}, wrong
	}
	place, ok := parsePlace(parts[1], parts[2], parts[3])
	if !ok {
		return inbox.Page{}, wrong
	}
	return inbox.Page{Time: at, Place: place}, nil
}

func parsePlace(topic, partition, offset string) (inbox.Place, bool) {
	p, partitionErr := strconv.ParseUint(partition, 10, 31)
	o, offsetErr := strconv.ParseUint(offset, 10, 63)
	return inbox.Place{Topic: topic, Partition: int32(p), Offset: int64(o)},
		partitionErr == nil && offsetErr == nil && topic != "" && storable(topic)
}

// storable reports whether PostgreSQL accepts the value as a text.
func storable(value string) bool {
	return utf8.ValidString(value) && !strings.Contains(value, "\x00")
}

// place returns the event in the address of the request.
func (r *request) place() (inbox.Place, error) {
	p, ok := parsePlace(r.http.PathValue("topic"), r.http.PathValue("partition"), r.http.PathValue("offset"))
	if !ok {
		return inbox.Place{}, &fault{http.StatusBadRequest, "The address names no place of an event."}
	}
	r.event = placeOf(inbox.Event{Topic: p.Topic, Partition: p.Partition, Offset: p.Offset})
	return p, nil
}

// id returns the request for a discard in the address of the request.
func (r *request) id() (uuid.UUID, error) {
	id, err := uuid.Parse(r.http.PathValue("id"))
	if err != nil {
		return uuid.UUID{}, &fault{http.StatusBadRequest, "The address names no request to discard an event."}
	}
	r.discard = id.String()
	return id, nil
}

// transact runs fn in a transaction of the tenant. An error before the first
// statement of fn is an outage of the database.
func (r *request) transact(ctx context.Context, access func(context.Context, db.Scope, func(context.Context, db.Tx) error) error,
	fn func(ctx context.Context, tx db.Tx) error,
) error {
	called := false
	err := access(ctx, db.Tenant(r.tenant), func(ctx context.Context, tx db.Tx) error {
		called = true
		return fn(ctx, tx)
	})
	if err != nil && (!called || db.Unavailable(err)) {
		return &runtime.Unavailable{Component: attempt.Database, Err: err}
	}
	return err
}

func (s *Server) show(ctx context.Context, r *request) (any, error) {
	place, err := r.place()
	if err != nil {
		return nil, err
	}
	var event inbox.Event
	var found bool
	err = r.transact(ctx, s.pool.Read, func(ctx context.Context, tx db.Tx) (err error) {
		event, found, err = s.inbox.Find(ctx, tx, place)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, &fault{http.StatusNotFound, "The event is not held, refused or discarded."}
	}
	var answer entry
	if err := answer.describe(event); err != nil {
		return nil, err
	}
	_, message, err := events.Decode(event.Headers, event.Payload)
	if err != nil {
		// The error names the type and quotes nothing of the payload. The
		// consumer holds an event for this error too.
		answer.ContentError = err.Error()
		return answer, nil
	}
	answer.Content, err = protojson.Marshal(classified.Redact(message))
	return answer, err
}

func (s *Server) release(ctx context.Context, r *request) (any, error) {
	place, err := r.place()
	if err != nil {
		return nil, err
	}
	return s.act(ctx, r, "kontor.release", func(ctx context.Context, tx db.Tx) (inbox.Event, error) {
		return s.inbox.Release(ctx, tx, place)
	})
}

func (s *Server) request(ctx context.Context, r *request) (any, error) {
	place, err := r.place()
	if err != nil {
		return nil, err
	}
	var body struct {
		Grounds string `json:"grounds"`
	}
	if err := json.UnmarshalRead(r.http.Body, &body, json.RejectUnknownMembers(true)); err != nil {
		return nil, &fault{http.StatusBadRequest, "The body is no JSON object with the grounds."}
	}
	if strings.TrimSpace(body.Grounds) == "" || utf8.RuneCountInString(body.Grounds) > longestGrounds || !storable(body.Grounds) {
		return nil, &fault{http.StatusBadRequest, fmt.Sprintf("The grounds are no text of 1 to %d characters.", longestGrounds)}
	}
	return s.act(ctx, r, "kontor.request-discard", func(ctx context.Context, tx db.Tx) (inbox.Event, error) {
		return s.inbox.RequestDiscard(ctx, tx, place, r.person.ID, body.Grounds)
	})
}

func (s *Server) withdraw(ctx context.Context, r *request) (any, error) {
	id, err := r.id()
	if err != nil {
		return nil, err
	}
	return s.act(ctx, r, "kontor.withdraw-discard", func(ctx context.Context, tx db.Tx) (inbox.Event, error) {
		return s.inbox.WithdrawDiscard(ctx, tx, id)
	})
}

func (s *Server) approve(ctx context.Context, r *request) (any, error) {
	id, err := r.id()
	if err != nil {
		return nil, err
	}
	return s.act(ctx, r, "kontor.discard", func(ctx context.Context, tx db.Tx) (inbox.Event, error) {
		event, request, err := s.inbox.Requested(ctx, tx, id)
		if err != nil {
			return event, err
		}
		if err := secondPerson(request.Person, r.person.ID); err != nil {
			return event, err
		}
		return s.inbox.ApproveDiscard(ctx, tx, id, r.person.ID)
	})
}

// secondPerson refuses an approval by the person of the request. Two persons
// of different providers can be one human being with two accounts, so an
// approval comes from the same provider.
func secondPerson(requested, approves string) error {
	first, _, _ := strings.Cut(requested, ":")
	second, _, _ := strings.Cut(approves, ":")
	switch {
	case requested == approves:
		return &fault{http.StatusForbidden, "You have requested the discard, so another operator has to approve it."}
	case first != second:
		return &fault{http.StatusForbidden, "The discard was requested by a person of another provider, so an operator of that provider has to approve it."}
	}
	return nil
}

// act runs a step that changes the state of an event, together with its audit
// record. A step that returns a fault has changed nothing. The transaction is
// committed all the same, because the record of the refusal has to stay.
func (s *Server) act(ctx context.Context, r *request, action string, step func(context.Context, db.Tx) (inbox.Event, error)) (any, error) {
	var refusal *fault
	err := r.transact(ctx, s.pool.Write, func(ctx context.Context, tx db.Tx) error {
		event, err := step(ctx, tx)
		var refused bool
		if refusal, refused = errors.AsType[*fault](err); err != nil && !refused {
			return err
		}
		r.event = placeOf(event)
		ctx = audit.With(ctx, audit.Cause{Service: s.service, Person: r.person.ID, Action: action, ID: event.ID})
		object := audit.Object{Type: event.Topic, ID: attempt.Clean(string(event.Key))}
		if refused {
			return audit.Refused(ctx, tx, object)
		}
		return audit.Changed(ctx, tx, object)
	})
	if err != nil {
		return nil, err
	}
	if refusal != nil {
		return nil, refusal
	}
	return map[string]string{"event": r.event}, nil
}
