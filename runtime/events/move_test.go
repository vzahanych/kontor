//go:build synctests

package events

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"kontor/runtime/db"
)

// The client of the broker waits for a mutex while its group assigns the
// partitions anew. The simulated clock stops during such a wait unless the
// tag synctests builds the client with mutexes that the clock knows.

// A second replica receives a partition after the first has finished and
// confirmed its event in hand.
func TestMove(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		var records []*kgo.Record
		for n := range 40 {
			record := recordOf(t, bank, "payment-1", wrapperspb.String(fmt.Sprintf("%d-%02d", n%2, n/2)))
			record.Partition = int32(n % 2)
			records = append(records, record)
		}
		f.publish(t, records...)
		handlers := func(replica string) map[string][]Handler {
			return texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
				time.Sleep(3 * time.Second)
				made.add(event.Value + " " + replica)
				return nil
			})
		}
		first := f.start(t, handlers("first"))
		time.Sleep(10 * time.Second)
		second := f.start(t, handlers("second"))
		time.Sleep(2 * time.Minute)
		second()
		first()
		list, replicas := made.made(), map[string]bool{}
		for partition := range 2 {
			var got, want []string
			for _, call := range list {
				event, replica, _ := strings.Cut(call, " ")
				if strings.HasPrefix(event, fmt.Sprint(partition)) {
					got = append(got, event)
					replicas[replica] = true
				}
			}
			for n := range 20 {
				want = append(want, fmt.Sprintf("%d-%02d", partition, n))
			}
			same(t, "calls", got, want)
		}
		if len(replicas) != 2 {
			t.Errorf("the replicas %v handled the events, want both", replicas)
		}
	})
}
