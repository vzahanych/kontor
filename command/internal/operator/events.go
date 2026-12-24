package operator

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"
	"time"
)

const eventsUsage = `usage: kontor events -env NAME -service NAME -tenant NAME [ACTION]
Works on the events that a service could not handle. Without an action it lists
the held keys.

  refused               lists the refused events
  discarded             lists the discarded events
  show PLACE            shows one event with its content
  release PLACE...      releases the keys of the named events
  discard PLACE GROUNDS requests the discard of an event
  approve ID            approves a request after a confirmation
  withdraw ID           withdraws a request

A place is the first column of a list, such as gateway.v1/3/48210.

`

// entry is the part of an event in a list that the command prints.
type entry struct {
	Event       string    `json:"event"`
	Type        string    `json:"type"`
	Key         string    `json:"key"`
	State       string    `json:"state"`
	Reason      string    `json:"reason"`
	HeldAt      time.Time `json:"held_at"`
	RefusedAt   time.Time `json:"refused_at"`
	DiscardedAt time.Time `json:"discarded_at"`
	Waiting     int64     `json:"waiting"`
	Discard     *discard  `json:"discard"`
}

type discard struct {
	ID          string `json:"id"`
	Grounds     string `json:"grounds"`
	RequestedBy string `json:"requested_by"`
	ApprovedBy  string `json:"approved_by"`
}

// Events sends requests to the operator interface of a service.
func (c *Command) Events(ctx context.Context, args []string) error {
	flags := c.flags("events", eventsUsage)
	name := flags.String("env", "", "`name` of the environment")
	service := flags.String("service", "", "`name` of the service")
	tenant := flags.String("tenant", "", "`name` of the tenant")
	if flags.Parse(args) != nil {
		return ErrUsage
	}
	action, words := "held", flags.Args()
	if len(words) > 0 {
		action, words = words[0], words[1:]
	}
	run := map[string]struct {
		fewest, most int
		run          func(*client, context.Context, []string) error
	}{
		"held":      {0, 0, listing("/held", heldLine)},
		"refused":   {0, 0, listing("/refused", refusedLine)},
		"discarded": {0, 0, listing("/discarded", discardedLine)},
		"show":      {1, 1, (*client).show},
		"release":   {1, len(words), (*client).release},
		"discard":   {2, 2, (*client).discard},
		"approve":   {1, 1, (*client).approve},
		"withdraw":  {1, 1, (*client).withdraw},
	}[action]
	if *name == "" || *service == "" || *tenant == "" || run.run == nil || len(words) < run.fewest || len(words) > run.most {
		flags.Usage()
		return ErrUsage
	}
	e, err := c.environment(*name)
	if err != nil {
		return err
	}
	s, err := c.client(e, *service, *tenant)
	if err != nil {
		return err
	}
	defer s.http.CloseIdleConnections()
	return run.run(s, ctx, words)
}

// pages calls visit for each entry of a list until it returns false.
func (c *client) pages(ctx context.Context, path string, visit func(entry) bool) error {
	var query url.Values
	for {
		data, err := c.send(ctx, http.MethodGet, path, query, nil)
		if err != nil {
			return err
		}
		var page struct {
			Entries []entry `json:"entries"`
			Next    string  `json:"next"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return fmt.Errorf("the answer of the service: %w", err)
		}
		for _, e := range page.Entries {
			if !visit(e) {
				return nil
			}
		}
		if page.Next == "" {
			return nil
		}
		query = url.Values{"after": {page.Next}}
	}
}

// listing returns the function that prints a list with one line for each
// entry. There is no line with the names of the columns, because a shell passes
// the first column on.
func listing(path string, line func(entry) []string) func(*client, context.Context, []string) error {
	return func(c *client, ctx context.Context, _ []string) error {
		table := tabwriter.NewWriter(c.command.Out, 0, 0, 2, ' ', 0)
		err := c.pages(ctx, path, func(e entry) bool {
			fmt.Fprintln(table, strings.Join(line(e), "\t"))
			return true
		})
		return errors.Join(err, table.Flush())
	}
}

func moment(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func heldLine(e entry) []string {
	line := []string{printable(e.Event), printable(e.State), moment(e.HeldAt), fmt.Sprintf("%d waiting", e.Waiting),
		printable(e.Type), printable(e.Key), printable(e.Reason)}
	if d := e.Discard; d != nil {
		line = append(line, "discard "+printable(d.ID)+" requested by "+printable(d.RequestedBy)+": "+printable(d.Grounds))
	}
	return line
}

func refusedLine(e entry) []string {
	return []string{printable(e.Event), moment(e.RefusedAt), printable(e.Type), printable(e.Key), printable(e.Reason)}
}

func discardedLine(e entry) []string {
	line := []string{printable(e.Event), moment(e.DiscardedAt), printable(e.Type), printable(e.Key), printable(e.Reason)}
	if d := e.Discard; d != nil {
		line = append(line, "requested by "+printable(d.RequestedBy)+", approved by "+printable(d.ApprovedBy)+": "+printable(d.Grounds))
	}
	return line
}

// eventPath returns the path of the event at a place.
func eventPath(place string) (string, error) {
	parts := strings.Split(place, "/")
	if len(parts) != 3 {
		return "", fmt.Errorf("%s is no place of an event, such as gateway.v1/3/48210", printable(place))
	}
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return "/events/" + strings.Join(parts, "/"), nil
}

func (c *client) show(ctx context.Context, words []string) error {
	path, err := eventPath(words[0])
	if err != nil {
		return err
	}
	data, err := c.send(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return err
	}
	event := jsontext.Value(data)
	if err := event.Indent(jsontext.WithIndent("  ")); err != nil {
		return fmt.Errorf("the answer of the service: %w", err)
	}
	_, err = fmt.Fprintln(c.command.Out, escape(string(event)))
	return err
}

// act sends an action and prints its event.
func (c *client) act(ctx context.Context, path string, body any, done string) error {
	data, err := c.send(ctx, http.MethodPost, path, nil, body)
	if err != nil {
		return err
	}
	var e entry
	if err := json.Unmarshal(data, &e); err != nil {
		return fmt.Errorf("the answer of the service: %w", err)
	}
	_, err = fmt.Fprintln(c.command.Out, done, printable(e.Event))
	return err
}

// release goes on after an event whose key cannot be released, and it stops
// when the login or the command ends.
func (c *client) release(ctx context.Context, places []string) error {
	failed := 0
	for i, place := range places {
		path, err := eventPath(place)
		if err == nil {
			err = c.act(ctx, path+"/release", nil, "released")
		}
		if err == nil {
			continue
		}
		if errors.Is(err, errExpired) || errors.Is(err, errRefused) || ctx.Err() != nil {
			return fmt.Errorf("%s and the %d places after it: %w", printable(place), len(places)-i-1, err)
		}
		fmt.Fprintf(c.command.Err, "%s: %v\n", printable(place), err)
		failed++
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d keys were not released", failed, len(places))
	}
	return nil
}

func (c *client) discard(ctx context.Context, words []string) error {
	path, err := eventPath(words[0])
	if err != nil {
		return err
	}
	return c.act(ctx, path+"/discard", map[string]string{"grounds": words[1]}, "requested the discard of")
}

func (c *client) withdraw(ctx context.Context, words []string) error {
	return c.act(ctx, "/discards/"+url.PathEscape(words[0])+"/withdraw", nil, "withdrew the request for")
}

// approve shows what the person approves before it asks for the confirmation.
func (c *client) approve(ctx context.Context, words []string) error {
	var requested *entry
	err := c.pages(ctx, "/held", func(e entry) bool {
		if e.Discard != nil && e.Discard.ID == words[0] {
			requested = &e
		}
		return requested == nil
	})
	if err != nil {
		return err
	}
	if requested == nil {
		return fmt.Errorf("there is no request %s", printable(words[0]))
	}
	if err := c.show(ctx, []string{requested.Event}); err != nil {
		return err
	}
	fmt.Fprintf(c.command.Out, "\nreason of the hold: %s\nrequested by:       %s\ngrounds:            %s\n\nThe service will never apply this event. Type yes to discard it: ",
		printable(requested.Reason), printable(requested.Discard.RequestedBy), printable(requested.Discard.Grounds))
	// The end of ctx does not end a read of the terminal.
	typed := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(c.command.In).ReadString('\n')
		typed <- line
	}()
	var line string
	select {
	case line = <-typed:
	case <-ctx.Done():
	}
	if strings.TrimSpace(line) != "yes" {
		return errors.New("the request was not approved")
	}
	return c.act(ctx, "/discards/"+url.PathEscape(words[0])+"/approve", nil, "discarded")
}
