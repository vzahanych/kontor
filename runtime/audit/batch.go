package audit

import (
	"crypto/sha512"
	"encoding/hex"
	"encoding/json/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// The number changes with every change of the bytes that the package
	// writes for the same records.
	format = 1

	largestBatch = 500 << 10

	// Every time has the six decimal places that PostgreSQL keeps.
	timeLayout = "2006-01-02T15:04:05.000000Z"
)

// heading is the first line of a batch.
type heading struct {
	Format   int    `json:"format"`
	Service  string `json:"service"`
	Tenant   string `json:"tenant"`
	Sequence int64  `json:"sequence"`
	Previous string `json:"previous"`
	SealedAt string `json:"sealed_at"`
}

// entry is the line of a record. A column without a value has no key.
type entry struct {
	Transaction uint64  `json:"transaction,string"`
	ID          int64   `json:"id"`
	RecordedAt  string  `json:"recorded_at"`
	Service     string  `json:"service"`
	Person      *string `json:"person,omitzero"`
	Action      string  `json:"action"`
	Cause       string  `json:"cause"`
	ObjectType  *string `json:"object_type,omitzero"`
	ObjectID    *string `json:"object_id,omitzero"`
	Version     *int64  `json:"version,omitzero"`
	EventHash   *string `json:"event_hash,omitzero"`
	Outcome     string  `json:"outcome"`
	Trace       *string `json:"trace,omitzero"`
}

// columns are the columns that scan reads, in the order of the fields.
const columns = "transaction_id, id, recorded_at, service, person, action, cause," +
	" object_type, object_id, version, encode(event_hash, 'hex'), outcome, trace_id"

// scan reads a row with the columns of an entry and the further ones, and it
// returns the time of the record.
func (e *entry) scan(row pgx.Row, further ...any) (time.Time, error) {
	var recordedAt time.Time
	err := row.Scan(append([]any{
		&e.Transaction, &e.ID, &recordedAt, &e.Service, &e.Person, &e.Action, &e.Cause,
		&e.ObjectType, &e.ObjectID, &e.Version, &e.EventHash, &e.Outcome, &e.Trace,
	}, further...)...)
	e.RecordedAt = recordedAt.UTC().Format(timeLayout)
	return recordedAt, err
}

// document returns the batch that begins with h and holds the first of the
// entries, as many as fit into the largest batch, and their number.
func document(h heading, entries []entry) (content []byte, held int, err error) {
	content, err = json.Marshal(h)
	if err != nil {
		return nil, 0, err
	}
	content = append(content, '\n')
	for i, e := range entries {
		line, err := json.Marshal(e)
		if err != nil {
			return nil, 0, err
		}
		if len(content)+len(line) >= largestBatch {
			return content, i, nil
		}
		content = append(append(content, line...), '\n')
	}
	return content, len(entries), nil
}

// link returns the value that a batch holds as the hash of the one before.
func link(hash []byte) string {
	if hash == nil {
		hash = make([]byte, sha512.Size384)
	}
	return hex.EncodeToString(hash)
}
