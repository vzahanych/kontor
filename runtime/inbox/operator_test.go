package inbox

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
	"uuid"

	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/outbox"
)

var (
	at        = time.Date(2026, 12, 24, 9, 12, 46, 310992000, time.UTC).Local()
	place     = Place{gateway, 3, 41}
	requestID = uuid.MustParse("0198f1c0-2222-7000-8000-000000000001")
	// acted is what an action returns of the received event.
	acted = Event{Topic: gateway, Partition: 3, Offset: 41, ID: "event-1", Key: []byte("payment-1")}
	list  = []any{gateway, int32(3), int64(41), "event-1", []byte("payment-1"), []string{"type"}, [][]byte{[]byte("PaymentMessageReceived")}, "no ledger account"}
)

func (f fixture) read(t *testing.T, work func(ctx context.Context, tx db.Tx) error) {
	t.Helper()
	if err := f.pool.Read(t.Context(), db.Tenant("bank-a"), work); err != nil {
		t.Fatal(err)
	}
}

func listed(values ...any) []any {
	return append(append([]any{}, list...), values...)
}

func TestLists(t *testing.T) {
	f := open(t)
	event := acted
	event.Headers = []outbox.Header{{Name: "type", Value: []byte("PaymentMessageReceived")}}
	f.tables.set("InboxListHeld", dbtest.Answer{Rows: [][]any{
		listed(false, at, int64(12), [16]byte(requestID), "a test", "staff:1", at.Add(time.Hour)),
		listed(true, at, int64(1), nil, nil, nil, nil),
	}})
	f.tables.set("InboxListRefused", dbtest.Answer{Rows: [][]any{listed(at)}})
	f.tables.set("InboxListDiscarded", dbtest.Answer{Rows: [][]any{listed("a test", "staff:1", at, "staff:2", at.Add(time.Hour))}})
	var held []Held
	var refused []Refused
	var discarded []Discarded
	work := func(page Page) func(context.Context, db.Tx) error {
		return func(ctx context.Context, tx db.Tx) error {
			var errs [3]error
			held, errs[0] = f.inbox.ListHeld(ctx, tx, page)
			refused, errs[1] = f.inbox.ListRefused(ctx, tx, page)
			discarded, errs[2] = f.inbox.ListDiscarded(ctx, tx, page)
			return errors.Join(errs[:]...)
		}
	}
	f.read(t, work(Page{}))
	f.expect(t, "tenant bank-a",
		fmt.Sprint("InboxListHeld [", time.Time{}.Local(), "  0 0 100]"),
		"InboxListRefused [infinity  0 0 100]",
		"InboxListDiscarded [infinity  0 0 100]", "commit")
	later := at.Add(time.Hour)
	if want := []Held{
		{Event: event, Reason: "no ledger account", Time: at, Waiting: 12, Request: &Request{requestID, "a test", "staff:1", later}},
		{Event: event, Reason: "no ledger account", Released: true, Time: at, Waiting: 1},
	}; !reflect.DeepEqual(held, want) {
		t.Errorf("the held keys are\n%v\nwant\n%v", held, want)
	}
	if want := []Refused{{event, "no ledger account", at}}; !reflect.DeepEqual(refused, want) {
		t.Errorf("the refused events are\n%v\nwant\n%v", refused, want)
	}
	if want := []Discarded{{event, "no ledger account", Request{Grounds: "a test", Person: "staff:1", Time: at}, "staff:2", later}}; !reflect.DeepEqual(discarded, want) {
		t.Errorf("the discarded events are\n%v\nwant\n%v", discarded, want)
	}

	f.read(t, work(Page{at, place}))
	if len(held)+len(refused)+len(discarded) != 0 {
		t.Errorf("the lists without a row are %v, %v and %v", held, refused, discarded)
	}
	page := fmt.Sprint(" [", at, " gateway.v1 3 41 100]")
	f.expect(t, "tenant bank-a", "InboxListHeld"+page, "InboxListRefused"+page, "InboxListDiscarded"+page, "commit")
}

func TestListFails(t *testing.T) {
	f := open(t)
	for name, list := range map[string]func(context.Context, db.Tx) error{
		"InboxListHeld":    func(ctx context.Context, tx db.Tx) error { _, err := f.inbox.ListHeld(ctx, tx, Page{}); return err },
		"InboxListRefused": func(ctx context.Context, tx db.Tx) error { _, err := f.inbox.ListRefused(ctx, tx, Page{}); return err },
		"InboxListDiscarded": func(ctx context.Context, tx db.Tx) error {
			_, err := f.inbox.ListDiscarded(ctx, tx, Page{})
			return err
		},
		"InboxFind": func(ctx context.Context, tx db.Tx) error { _, _, err := f.inbox.Find(ctx, tx, place); return err },
	} {
		f.tables.set(name, dbtest.Answer{Code: "42501"})
		if err := f.pool.Read(t.Context(), db.Tenant("bank-a"), list); err == nil {
			t.Errorf("%s returned no error for a statement that failed", name)
		}
	}
}

func TestFind(t *testing.T) {
	f := open(t)
	f.tables.set("InboxFind", rows("event-1", []byte("payment-1"), []string{"type"}, [][]byte{[]byte("PaymentMessageReceived")}, []byte("message")))
	for _, want := range []bool{true, false} {
		f.read(t, func(ctx context.Context, tx db.Tx) error {
			e, ok, err := f.inbox.Find(ctx, tx, place)
			if ok != want || ok && !reflect.DeepEqual(e, received) {
				t.Errorf("Find returned %v and %t, want %t", e, ok, want)
			}
			return err
		})
		f.expect(t, "tenant bank-a", "InboxFind [gateway.v1 3 41]", "commit")
	}
}

func TestActions(t *testing.T) {
	f := open(t)
	const (
		event   = "InboxHeldEvent [gateway.v1 3 41]"
		locked  = "InboxLock [gateway.v1 payment-1]"
		head    = "InboxFirst [gateway.v1 payment-1]"
		request = "InboxRequestDiscard [gateway.v1 payment-1 3 41 a test staff:1]"
	)
	id := fmt.Sprint([16]byte(requestID))
	read, remove, move := "InboxRequested ["+id+"]", "InboxWithdrawDiscard ["+id+"]", "InboxDiscard ["+id+" staff:2]"
	release := func(ctx context.Context, tx db.Tx) (Event, error) { return f.inbox.Release(ctx, tx, place) }
	discard := func(ctx context.Context, tx db.Tx) (Event, error) {
		return f.inbox.RequestDiscard(ctx, tx, place, "staff:1", "a test")
	}
	withdraw := func(ctx context.Context, tx db.Tx) (Event, error) { return f.inbox.WithdrawDiscard(ctx, tx, requestID) }
	approve := func(ctx context.Context, tx db.Tx) (Event, error) {
		return f.inbox.ApproveDiscard(ctx, tx, requestID, "staff:2")
	}
	found, free, held := rows("event-1", []byte("payment-1")), rows(true), rows(false)
	atHead, later := rows(int32(3), int64(41)), rows(int32(3), int64(40))
	otherPartition := rows(int32(2), int64(41))
	stored := rows(gateway, int32(3), int64(41), "event-1", []byte("payment-1"), "a test", "staff:1", at)
	failed := errors.New("any")
	type answers map[string]dbtest.Answer
	for name, test := range map[string]struct {
		act     func(context.Context, db.Tx) (Event, error)
		answers answers
		err     error
		sent    []string
	}{
		"release": {release, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": atHead}, nil,
			[]string{event, locked, head, "InboxRelease [gateway.v1 payment-1]"}},
		"release of a missing event":      {release, nil, ErrMissing, []string{event}},
		"release of a key that ended":     {release, answers{"InboxHeldEvent": found}, ErrMissing, []string{event, locked}},
		"release of a released key":       {release, answers{"InboxHeldEvent": found, "InboxLock": free}, ErrReleased, []string{event, locked}},
		"release behind an earlier event": {release, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": later}, ErrNotFirst, []string{event, locked, head}},
		"release behind a partition":      {release, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": otherPartition}, ErrNotFirst, []string{event, locked, head}},
		"release that fails":              {release, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": atHead, "InboxRelease": {Code: "42501"}}, failed, []string{event, locked, head, "InboxRelease [gateway.v1 payment-1]"}},
		"request": {discard, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": atHead, "InboxRequestDiscard": one}, nil,
			[]string{event, locked, head, request}},
		"second request":                {discard, answers{"InboxHeldEvent": found, "InboxLock": held, "InboxFirst": atHead}, ErrRequested, []string{event, locked, head, request}},
		"request for a released key":    {discard, answers{"InboxHeldEvent": found, "InboxLock": free}, ErrReleased, []string{event, locked}},
		"withdrawal":                    {withdraw, answers{"InboxWithdrawDiscard": rows(gateway, int32(3), int64(41), "event-1", []byte("payment-1"))}, nil, []string{remove}},
		"withdrawal without a request":  {withdraw, nil, ErrMissing, []string{remove}},
		"approval":                      {approve, answers{"InboxRequested": stored, "InboxLock": held, "InboxFirst": atHead, "InboxDiscard": one}, nil, []string{read, locked, head, move, "InboxUnholdEmpty [gateway.v1 payment-1]"}},
		"approval without a request":    {approve, nil, ErrMissing, []string{read}},
		"approval after a release":      {approve, answers{"InboxRequested": stored, "InboxLock": free}, ErrReleased, []string{read, locked}},
		"approval of a later event":     {approve, answers{"InboxRequested": stored, "InboxLock": held, "InboxFirst": later}, ErrNotFirst, []string{read, locked, head}},
		"approval after another one":    {approve, answers{"InboxRequested": stored, "InboxLock": held, "InboxFirst": atHead}, ErrMissing, []string{read, locked, head, move}},
		"approval by the same person":   {approve, answers{"InboxRequested": stored, "InboxLock": held, "InboxFirst": atHead, "InboxDiscard": {Code: "23514"}}, failed, []string{read, locked, head, move}},
		"approval that leaves an error": {approve, answers{"InboxRequested": stored, "InboxLock": held, "InboxFirst": atHead, "InboxDiscard": one, "InboxUnholdEmpty": {Code: "42501"}}, failed, []string{read, locked, head, move, "InboxUnholdEmpty [gateway.v1 payment-1]"}},
	} {
		clear(f.tables.answers)
		for statement, answer := range test.answers {
			f.tables.set(statement, answer)
		}
		var e Event
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			e, err = test.act(ctx, tx)
			return err
		})
		switch {
		case test.err == nil:
			if err != nil || !reflect.DeepEqual(e, acted) {
				t.Errorf("%s: returned %v and %v, want the event", name, e, err)
			}
		case test.err == failed:
			if err == nil {
				t.Errorf("%s: returned no error", name)
			}
		case !errors.Is(err, test.err):
			t.Errorf("%s: returned %v, want %v", name, err, test.err)
		}
		end := "rollback"
		if test.err == nil {
			end = "commit"
		}
		f.expect(t, append(append([]string{"tenant bank-a"}, test.sent...), end)...)
	}
}

func TestRequested(t *testing.T) {
	f := open(t)
	f.tables.set("InboxRequested", rows(gateway, int32(3), int64(41), "event-1", []byte("payment-1"), "a test", "staff:1", at))
	f.read(t, func(ctx context.Context, tx db.Tx) error {
		e, r, err := f.inbox.Requested(ctx, tx, requestID)
		if !reflect.DeepEqual(e, acted) || r.ID != requestID || r.Grounds != "a test" || r.Person != "staff:1" || !r.Time.Equal(at) {
			t.Errorf("Requested returned %v and %v", e, r)
		}
		return err
	})
}
