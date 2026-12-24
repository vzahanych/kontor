package audit

import (
	"crypto/sha512"
	"slices"
	"strings"
	"testing"
)

// An auditor computes the hash of a stored batch, and the verification
// builds the batch again, so its bytes may never change. The values hold
// characters that an encoder can write in several ways.
const stored = `{"format":1,"service":"incoming-payments","tenant":"bank-a","sequence":1,"previous":"000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","sealed_at":"2026-12-23T09:12:40.000000Z"}
{"transaction":"18446744073709551615","id":6,"recorded_at":"2026-12-23T09:12:31.204510Z","service":"screening","action":"screening.v1.ScreeningCleared","cause":"event-1","object_type":"payment","object_id":"payment-1","version":3,"event_hash":"0a0b","outcome":"done","trace":"0af7651916cd43dd8448eb211c80319c"}
{"transaction":"657919","id":7,"recorded_at":"2026-12-23T09:12:32.000000Z","service":"incoming-payments","person":"person-1","action":"release","cause":"<&>\"\\\u0001\t/ü€𝄞` + "\u2028" + `","outcome":"refused"}
`

func TestDocument(t *testing.T) {
	entries := []entry{
		{
			Transaction: 18446744073709551615, ID: 6, RecordedAt: "2026-12-23T09:12:31.204510Z",
			Service: "screening", Action: "screening.v1.ScreeningCleared", Cause: "event-1",
			ObjectType: new("payment"), ObjectID: new("payment-1"), Version: new(int64(3)), EventHash: new("0a0b"),
			Outcome: "done", Trace: new("0af7651916cd43dd8448eb211c80319c"),
		},
		{
			Transaction: 657919, ID: 7, RecordedAt: "2026-12-23T09:12:32.000000Z",
			Service: "incoming-payments", Person: new("person-1"), Action: "release", Cause: "<&>\"\\\x01\t/ü€𝄞\u2028", Outcome: "refused",
		},
	}
	h := heading{
		Format: format, Service: "incoming-payments", Tenant: "bank-a", Sequence: 1,
		Previous: link(nil), SealedAt: "2026-12-23T09:12:40.000000Z",
	}
	content, held, err := document(h, entries)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != stored || held != 2 {
		t.Errorf("the batch with %d records is\n%s\nwant\n%s", held, content, stored)
	}
	if got, want := link([]byte{0xab}), "ab"; got != want {
		t.Errorf("the link is %s, want %s", got, want)
	}
}

func TestLargestDocument(t *testing.T) {
	long := strings.Repeat("\x01", longestValue)
	longest := entry{
		Service: long, Person: &long, Action: long, Cause: long, ObjectType: &long, ObjectID: &long,
		EventHash: new(strings.Repeat("0", 2*sha512.Size384)), Outcome: "refused",
	}
	empty, _, err := document(heading{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	single, held, err := document(heading{}, []entry{longest})
	if err != nil || held != 1 {
		t.Fatalf("the longest record does not fit into a batch: %v", err)
	}
	content, held, err := document(heading{}, slices.Repeat([]entry{longest}, batchRecords))
	if err != nil {
		t.Fatal(err)
	}
	line := len(single) - len(empty)
	if len(content) != len(empty)+held*line || len(content) > largestBatch || len(content)+line <= largestBatch {
		t.Errorf("the batch has %d bytes with %d records of %d bytes, and the largest has %d", len(content), held, line, largestBatch)
	}
}
