// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package admin

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"kontor/runtime/audit/audittest"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/inbox"
	"kontor/runtime/inbox/inboxtest"
	"kontor/runtime/internal/classified/classifiedtest"
	"kontor/runtime/oidc/oidctest"
)

const (
	service   = identitytest.Service
	bankA     = "/v1/tenants/bank-a"
	event     = bankA + "/events/gateway.v1/3/41"
	requestID = "0198f1c0-2222-7000-8000-000000000001"
	traceID   = "0af7651916cd43dd8448eb211c80319c"
)

var (
	at         = time.Date(2026, 12, 24, 9, 12, 46, 310992000, time.UTC)
	storedName = []string{"ce_specversion", "ce_id", "ce_source", "ce_type", "ce_time", "ce_tenant", "ce_dataschema", "content-type", "traceparent"}
	discardID  = [16]byte{0x01, 0x98, 0xf1, 0xc0, 0x22, 0x22, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1}
)

func init() {
	received := classifiedtest.Message("Received", "").Descriptor()
	if err := protoregistry.GlobalTypes.RegisterMessage(dynamicpb.NewMessageType(received)); err != nil {
		panic(err)
	}
}

func headers(kind string) [][]byte {
	var values [][]byte
	for _, value := range []string{"1.0", "event-1", "gateway", kind, "2026-12-24T10:12:31.5+01:00", "bank-a", "kontor:test.v1.events/1", "application/protobuf", "00-" + traceID + "-b7ad6b7169203331-01"} {
		values = append(values, []byte(value))
	}
	return values
}

// listed returns the columns with which a list describes an event.
func listed(offset int64, further ...any) []any {
	return append([]any{"gateway.v1", int32(3), offset, "event-1", []byte("payment-1"), storedName, headers("test.v1.Received"), "no ledger account"}, further...)
}

func rows(values ...any) dbtest.Answer { return dbtest.Answer{Rows: [][]any{values}} }

var (
	one         = dbtest.Answer{Affected: 1}
	found       = rows("event-1", []byte("payment-1"))
	isHeld      = rows(false)
	isReleased  = rows(true)
	isFirst     = rows(int32(3), int64(41))
	isRequested = rows("gateway.v1", int32(3), int64(41), "event-1", []byte("payment-1"), "a test", "staff:first", at)
	isWithdrawn = rows("gateway.v1", int32(3), int64(41), "event-1", []byte("payment-1"))
)

type answers map[string]dbtest.Answer

// database answers a statement by its name and records what it received.
type database struct {
	mu       sync.Mutex
	answers  answers
	received []string
	// reached gets a value when a statement waits for the end of wait.
	reached, wait chan struct{}
}

func (d *database) script(s dbtest.Statement) dbtest.Answer {
	name := dbtest.Name(s.SQL)
	d.mu.Lock()
	reached, wait := d.reached, d.wait
	d.mu.Unlock()
	if wait != nil {
		select {
		case reached <- struct{}{}:
		default:
		}
		<-wait
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	line := s.SQL
	if strings.HasPrefix(s.SQL, "-- name: ") {
		line = name
	}
	for _, argument := range s.Args {
		if data, ok := argument.([]byte); ok {
			argument = string(data)
		}
		line += fmt.Sprintf(" %v", argument)
	}
	d.received = append(d.received, line)
	return d.answers[name]
}

func (d *database) set(a answers) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.answers = a
}

func (d *database) take() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	defer func() { d.received = nil }()
	return d.received
}

type logs struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (l *logs) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Write(line)
}

// take returns the lines of the package since the last call.
func (l *logs) take(t *testing.T) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	defer l.buffer.Reset()
	var lines []map[string]any
	for line := range strings.Lines(l.buffer.String()) {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		if fields["msg"] == "operator request" {
			lines = append(lines, fields)
		}
	}
	return lines
}

type fixture struct {
	*testing.T
	id       *identity.Identity
	server   *Server
	database *database
	logs     *logs
	http     *http.Client
	staff    *oidctest.Provider
	partner  *oidctest.Provider
	first    *oidctest.Person
	second   *oidctest.Person
	nonce    *string
	stop     context.CancelFunc
	ended    chan error
}

// open starts a server with a stand-in for each component that it needs.
func open(t *testing.T) fixture {
	t.Helper()
	written := new(logs)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(written, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	vault := identitytest.NewVault(identitytest.NewAuthority())
	staff, partner := oidctest.Listen(t, vault.Authority), oidctest.Listen(t, vault.Authority)
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384", "person_token": ["ES384"]},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"tenants": ["bank-a", "bank-b", "bank-c"],
		"oidc": [%s, %s]
	}`, vault.Listen(t), staff.Declaration("staff", "bank-a", "bank-b"), partner.Declaration("partner", "bank-a")))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	data := &database{}
	standin := dbtest.NewPooler(vault.Authority, time.Now())
	t.Cleanup(standin.Close)
	standin.Script, standin.Shapes = data.script, maps.Clone(inboxtest.Shapes)
	standin.Shapes["AuditRecord"] = audittest.Record
	pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 2, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	in, err := inbox.New()
	if err != nil {
		t.Fatal(err)
	}
	server, err := newServer(id, pool, in, Config{Service: service, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	if server.listener, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	f := fixture{
		T: t, id: id, server: server, database: data, logs: written, staff: staff, partner: partner,
		first: staff.Login("first", "/operators"), second: staff.Login("second", "/operators"),
		nonce: new(string), stop: stop, ended: make(chan error, 1),
	}
	go func() { f.ended <- server.Run(ctx) }()
	t.Cleanup(stop)
	f.http = f.client(id.Client(service))
	data.take()
	return f
}

// client returns a client that opens its connections to the server, whatever
// the name in the address is.
func (f fixture) client(config *tls.Config) *http.Client {
	config.GetClientCertificate = nil
	transport := &http.Transport{TLSClientConfig: config, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "tcp", f.server.listener.Addr().String())
	}}
	f.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

type response struct {
	status int
	header http.Header
	text   string
	body   map[string]any
}

// send sends a request with the headers of a proof for another address when
// proven is not the one of the request.
func (f fixture) send(p *oidctest.Person, method, address, proven, body string) response {
	f.Helper()
	r, err := http.NewRequestWithContext(f.Context(), method, "https://"+service+address, strings.NewReader(body))
	if err != nil {
		f.Fatal(err)
	}
	if p != nil {
		r.Header = p.Header(method, "https://"+service+proven, *f.nonce)
	}
	answer, err := f.http.Do(r)
	if err != nil {
		f.Fatal(err)
	}
	defer answer.Body.Close()
	data, err := io.ReadAll(answer.Body)
	if err != nil {
		f.Fatal(err)
	}
	result := response{status: answer.StatusCode, header: answer.Header, text: string(data)}
	if err := json.Unmarshal(data, &result.body); err != nil {
		f.Fatalf("the answer %d to %s holds no JSON object: %q", answer.StatusCode, address, data)
	}
	if answer.Header.Get("Cache-Control") != "no-store" || answer.Header.Get("Content-Type") != "application/json" {
		f.Errorf("the answer to %s has the headers %v", address, answer.Header)
	}
	return result
}

// call sends a request as the command does, which takes a nonce from the
// first answer.
func (f fixture) call(p *oidctest.Person, method, address, body string) response {
	f.Helper()
	proven, _, _ := strings.Cut(address, "?")
	answer := f.send(p, method, address, proven, body)
	if nonce := answer.header.Get("DPoP-Nonce"); answer.status == http.StatusUnauthorized && nonce != "" {
		*f.nonce = nonce
		answer = f.send(p, method, address, proven, body)
	}
	return answer
}

func TestAnswers(t *testing.T) {
	f := open(t)
	guest, partner := f.staff.Login("guest", "/guests"), f.partner.Login("first", "/operators")
	first := answers{"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst}
	with := func(name string, answer dbtest.Answer) answers {
		all := maps.Clone(first)
		all[name] = answer
		return all
	}
	grounds := func(text string) string {
		data, err := json.Marshal(map[string]string{"grounds": text})
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	const wrongGrounds, wrongPage = "The grounds are no text of 1 to 1000 characters.", "The parameter after is not the value of a page."
	const noPlace, noAddress = "The address names no place of an event.", "The address does not exist."
	const noOperator, noBody = "You are no operator of this tenant.", "The body is no JSON object with the grounds."
	for name, test := range map[string]struct {
		person                *oidctest.Person
		method, address, body string
		answers               answers
		status                int
		sentence              string
	}{
		"list":                        {f.first, "GET", bankA + "/held", "", nil, 200, ""},
		"list of another provider":    {partner, "GET", bankA + "/held", "", nil, 200, ""},
		"no role":                     {guest, "GET", bankA + "/held", "", nil, 403, noOperator},
		"no role for an action":       {guest, "POST", event + "/release", "", first, 403, noOperator},
		"tenant of no provider":       {f.first, "GET", "/v1/tenants/bank-c/held", "", nil, 403, noOperator},
		"tenant of the other one":     {partner, "GET", "/v1/tenants/bank-b/held", "", nil, 403, noOperator},
		"unknown tenant":              {f.first, "GET", "/v1/tenants/bank-x/held", "", nil, 403, noOperator},
		"partition with a letter":     {f.first, "GET", bankA + "/events/gateway.v1/x/41", "", nil, 400, noPlace},
		"partition that is too large": {f.first, "GET", bankA + "/events/gateway.v1/2147483648/41", "", nil, 400, noPlace},
		"negative offset":             {f.first, "POST", bankA + "/events/gateway.v1/3/-41/release", "", first, 400, noPlace},
		"offset that is too large":    {f.first, "POST", bankA + "/events/gateway.v1/3/9223372036854775808/release", "", first, 400, noPlace},
		"topic with a zero byte":      {f.first, "GET", bankA + "/events/gate%00way/3/41", "", nil, 400, noPlace},
		"topic that is no text":       {f.first, "GET", bankA + "/events/gate%ffway/3/41", "", nil, 400, noPlace},
		"wrong identifier":            {f.first, "POST", bankA + "/discards/7/approve", "", nil, 400, "The address names no request to discard an event."},
		"page without a place":        {f.first, "GET", bankA + "/held?after=2026-12-24T09:12:46Z", "", nil, 400, wrongPage},
		"page without a time":         {f.first, "GET", bankA + "/refused?after=x/gateway.v1/3/41", "", nil, 400, wrongPage},
		"page with a wrong place":     {f.first, "GET", bankA + "/discarded?after=2026-12-24T09:12:46Z/gateway.v1/3/x", "", nil, 400, wrongPage},
		"two pages":                   {f.first, "GET", bankA + "/held?after=2026-12-24T09:12:46Z/gateway.v1/3/41&after=x", "", nil, 400, wrongPage},
		"query that cannot be read":   {f.first, "GET", bankA + "/held?after=%zz", "", nil, 400, wrongPage},
		"no body":                     {f.first, "POST", event + "/discard", "", first, 400, noBody},
		"other key in the body":       {f.first, "POST", event + "/discard", `{"grounds": "a test", "note": "x"}`, first, 400, noBody},
		"body that is too large":      {f.first, "POST", event + "/discard", grounds(strings.Repeat("x", largestBody)), first, 400, noBody},
		"empty grounds":               {f.first, "POST", event + "/discard", grounds(" \n"), first, 400, wrongGrounds},
		"grounds with a zero byte":    {f.first, "POST", event + "/discard", grounds("a\x00b"), first, 400, wrongGrounds},
		"long grounds":                {f.first, "POST", event + "/discard", grounds(strings.Repeat("ü", 1001)), first, 400, wrongGrounds},
		"longest grounds":             {f.first, "POST", event + "/discard", grounds(strings.Repeat("ü", 1000)), with("InboxRequestDiscard", one), 200, ""},
		"unknown address":             {f.first, "GET", bankA + "/unknown", "", nil, 404, noAddress},
		"other method":                {f.first, "POST", bankA + "/held", "", nil, 404, noAddress},
		"address that is not clean":   {f.first, "GET", bankA + "//held", "", nil, 404, noAddress},
		"unknown event":               {f.first, "GET", event, "", nil, 404, "The event is not held, refused or discarded."},
		"release of an unknown event": {f.first, "POST", event + "/release", "", nil, 404, "The event is not held, or the request to discard it does not exist."},
		"unknown request":             {f.first, "POST", bankA + "/discards/" + requestID + "/withdraw", "", nil, 404, "The event is not held, or the request to discard it does not exist."},
		"released key":                {f.first, "POST", event + "/release", "", with("InboxLock", isReleased), 409, "The key of the event is released already."},
		"later event":                 {f.first, "POST", event + "/release", "", with("InboxFirst", rows(int32(3), int64(40))), 409, "Another event of the key comes before this one."},
		"second request":              {f.first, "POST", event + "/discard", grounds("a test"), first, 409, "The discard of the event is requested already."},
		"database that stops":         {f.first, "GET", bankA + "/held", "", answers{"InboxListHeld": {Code: "57P01", Fatal: true}}, 503, "The database cannot be reached."},
		"database that fails first":   {f.first, "GET", bankA + "/held", "", answers{"Settings": {Code: "42501"}}, 503, "The database cannot be reached."},
		"other error":                 {f.first, "GET", bankA + "/held", "", answers{"InboxListHeld": {Code: "42501", Message: "secret"}}, 500, "The service could not answer the request."},
		"audit record that fails":     {f.first, "POST", event + "/release", "", with("AuditRecord", dbtest.Answer{Code: "42501"}), 500, "The service could not answer the request."},
	} {
		f.database.set(test.answers)
		f.database.take()
		answer := f.call(test.person, test.method, test.address, test.body)
		if sentence, _ := answer.body["error"].(string); answer.status != test.status || sentence != test.sentence {
			t.Errorf("%s: the answer is %d %q, want %d %q", name, answer.status, answer.text, test.status, test.sentence)
		}
		received := f.database.take()
		if test.status == 400 || test.status == 403 {
			if len(received) != 0 {
				t.Errorf("%s: the database received %q", name, received)
			}
		} else if test.method == "POST" && test.status != 200 && slices.Contains(received, "commit") {
			t.Errorf("%s: the transaction was committed", name)
		}
	}
}

func TestUnprovenRequest(t *testing.T) {
	f := open(t)
	answer := f.send(nil, "GET", bankA+"/held", "", "")
	if answer.status != 401 || answer.header.Get("WWW-Authenticate") != `DPoP algs="ES384"` || answer.header.Get("DPoP-Nonce") != "" {
		t.Errorf("a request without a token got %d with %v", answer.status, answer.header)
	}
	answer = f.send(f.first, "GET", bankA+"/held", bankA+"/held", "")
	if answer.status != 401 || answer.header.Get("WWW-Authenticate") != `DPoP error="use_dpop_nonce", algs="ES384"` || answer.header.Get("DPoP-Nonce") == "" {
		t.Errorf("a request without a nonce got %d with %v", answer.status, answer.header)
	}
	*f.nonce = answer.header.Get("DPoP-Nonce")

	f.database.set(answers{"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst})
	for name, proven := range map[string]string{
		"another event":  bankA + "/events/gateway.v1/3/42/release",
		"another action": event + "/discard",
		"another tenant": "/v1/tenants/bank-b/events/gateway.v1/3/41/release",
	} {
		if answer := f.send(f.first, "POST", event+"/release", proven, ""); answer.status != 401 || !strings.Contains(answer.header.Get("WWW-Authenticate"), "invalid_dpop_proof") {
			t.Errorf("a proof for %s got %d with %v", name, answer.status, answer.header)
		}
	}
	if answer := f.send(nil, "GET", "/unknown", "", ""); answer.status != 401 {
		t.Errorf("a request without a token learns with %d that an address does not exist", answer.status)
	}

	// The proof names the service, so the header Host of the client decides
	// nothing.
	r, err := http.NewRequestWithContext(t.Context(), "POST", "https://"+service+event+"/release", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Host = "screening"
	r.Header = f.first.Header("POST", "https://screening"+event+"/release", *f.nonce)
	refused, err := f.http.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	refused.Body.Close()
	if refused.StatusCode != 401 {
		t.Errorf("a proof for another service got %d", refused.StatusCode)
	}
	if received := f.database.take(); len(received) != 0 {
		t.Errorf("the database received %q", received)
	}
	if lines := f.logs.take(t); len(lines) != 0 {
		t.Errorf("the requests without a person were logged: %v", lines)
	}
}

func TestProviderIsAway(t *testing.T) {
	f := open(t)
	*f.nonce = f.send(f.first, "GET", bankA+"/held", bankA+"/held", "").header.Get("DPoP-Nonce")
	f.staff.Close()
	answer := f.send(f.first, "GET", bankA+"/held", bankA+"/held", "")
	if answer.status != 503 || answer.body["error"] != "The provider of your token cannot be reached." {
		t.Errorf("the answer is %d %q", answer.status, answer.text)
	}
}

func TestLists(t *testing.T) {
	f := open(t)
	later := at.Add(time.Hour)
	common := func(further map[string]any) map[string]any {
		all := map[string]any{
			"event": "gateway.v1/3/41", "id": "event-1", "type": "test.v1.Received", "source": "gateway",
			"time": "2026-12-24T09:12:31.5Z", "trace": traceID, "key": "payment-1", "reason": "no ledger account",
		}
		maps.Copy(all, further)
		return all
	}
	released := listed(41, true, at, int64(1), nil, nil, nil, nil)
	released[4] = []byte("a\xff\x00b")
	f.database.set(answers{
		"InboxListHeld": {Rows: [][]any{
			listed(41, false, at, int64(12), discardID, "a test", "staff:first", later), released,
		}},
		"InboxListRefused":   {Rows: [][]any{listed(41, at)}},
		"InboxListDiscarded": {Rows: [][]any{listed(41, "a test", "staff:first", at, "staff:second", later)}},
	})
	for name, want := range map[string][]any{
		"held": {
			common(map[string]any{"state": "held", "held_at": "2026-12-24T09:12:46.310992Z", "waiting": 12.0, "discard": map[string]any{
				"id": requestID, "grounds": "a test", "requested_by": "staff:first", "requested_at": "2026-12-24T10:12:46.310992Z",
			}}),
			common(map[string]any{"state": "released", "held_at": "2026-12-24T09:12:46.310992Z", "waiting": 1.0, "key": "a\uFFFD\x00b"}),
		},
		"refused": {common(map[string]any{"refused_at": "2026-12-24T09:12:46.310992Z"})},
		"discarded": {common(map[string]any{"discarded_at": "2026-12-24T10:12:46.310992Z", "discard": map[string]any{
			"grounds": "a test", "requested_by": "staff:first", "requested_at": "2026-12-24T09:12:46.310992Z", "approved_by": "staff:second",
		}})},
	} {
		answer := f.call(f.first, "GET", bankA+"/"+name, "")
		if answer.status != 200 || !reflect.DeepEqual(answer.body, map[string]any{"entries": want}) {
			t.Errorf("the list %s is %d\n%s\nwant\n%v", name, answer.status, answer.text, want)
		}
	}

	f.database.set(nil)
	f.database.take()
	if answer := f.call(f.first, "GET", bankA+"/refused", ""); answer.text != `{"entries":[]}` {
		t.Errorf("an empty list is %s", answer.text)
	}
	if received := f.database.take(); len(received) == 0 || received[0] != "begin read only" {
		t.Errorf("the database received %q for a list", received)
	}
}

func TestPages(t *testing.T) {
	f := open(t)
	var full [][]any
	for offset := range int64(inbox.PageSize) {
		full = append(full, listed(offset, at))
	}
	f.database.set(answers{"InboxListRefused": {Rows: full}})
	next, _ := f.call(f.first, "GET", bankA+"/refused", "").body["next"].(string)
	if want := "2026-12-24T09:12:46.310992Z/gateway.v1/3/99"; next != want {
		t.Fatalf("the next page is %q, want %q", next, want)
	}
	f.database.set(answers{"InboxListRefused": {Rows: full[1:]}})
	f.database.take()
	answer := f.call(f.first, "GET", bankA+"/refused?after="+url.QueryEscape(next), "")
	if _, more := answer.body["next"]; answer.status != 200 || more {
		t.Errorf("the last page is %d with a next one: %t", answer.status, more)
	}
	if want := fmt.Sprintf("InboxListRefused %v gateway.v1 3 99 100", at.Local()); !slices.Contains(f.database.take(), want) {
		t.Errorf("the database did not receive %q", want)
	}
}

func TestShow(t *testing.T) {
	f := open(t)
	payload, err := proto.Marshal(classifiedtest.Message("Received", classifiedtest.Payment))
	if err != nil {
		t.Fatal(err)
	}
	f.database.set(answers{"InboxFind": rows("event-1", []byte("payment-1"), storedName, headers("test.v1.Received"), payload)})
	answer := f.call(f.first, "GET", event, "")
	content, _ := answer.body["content"].(map[string]any)
	payment, _ := content["payment"].(map[string]any)
	if answer.status != 200 || answer.body["event"] != "gateway.v1/3/41" || answer.body["key"] != "payment-1" ||
		content["id"] != "payment-1" || payment["amount"] != "[financial]" || payment["currency"] != "EUR" {
		t.Errorf("the event is %d %s", answer.status, answer.text)
	}
	for _, secret := range []string{"125000", "Erika", "Bank", "three", "second"} {
		if strings.Contains(answer.text, secret) {
			t.Errorf("the answer holds the classified value %s", secret)
		}
	}

	for name, test := range map[string]struct {
		kind    string
		payload string
		want    string
	}{
		"broken payload": {"test.v1.Received", "\x0a\xffErika", "events: the payload of the type test.v1.Received: "},
		"unknown type":   {"test.v1.Unknown", "Erika", "events: the type test.v1.Unknown: "},
	} {
		f.database.set(answers{"InboxFind": rows("event-1", []byte("payment-1"), storedName, headers(test.kind), []byte(test.payload))})
		answer := f.call(f.first, "GET", event, "")
		reason, _ := answer.body["content_error"].(string)
		if _, ok := answer.body["content"]; ok || answer.status != 200 || !strings.HasPrefix(reason, test.want) || strings.Contains(answer.text, "Erika") {
			t.Errorf("%s: the event is %d %s", name, answer.status, answer.text)
		}
	}
}

func TestActions(t *testing.T) {
	f := open(t)
	partner := f.partner.Login("second", "/operators")
	first := answers{"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst, "InboxRequestDiscard": one}
	approval := answers{"InboxRequested": isRequested, "InboxLock": isHeld, "InboxFirst": isFirst, "InboxDiscard": one}
	discards := bankA + "/discards/" + requestID
	odd := maps.Clone(first)
	odd["InboxHeldEvent"] = rows("event-1", []byte("a\xff\x00b"))
	id := fmt.Sprint(discardID)
	record := func(person, action, key, outcome string) string {
		return fmt.Sprintf("AuditRecord incoming-payments %s %s event-1 gateway.v1 %s 0 <nil> %s ", person, action, key, outcome)
	}
	for name, test := range map[string]struct {
		person        *oidctest.Person
		address, body string
		answers       answers
		status        int
		// change is the last statement before the audit record.
		change, record string
	}{
		"release":             {f.first, event + "/release", "", first, 200, "InboxRelease gateway.v1 payment-1", record("staff:first", "kontor.release", "payment-1", "done")},
		"request":             {f.first, event + "/discard", `{"grounds": "a test"}`, first, 200, "InboxRequestDiscard gateway.v1 payment-1 3 41 a test staff:first", record("staff:first", "kontor.request-discard", "payment-1", "done")},
		"withdrawal":          {f.second, discards + "/withdraw", "", answers{"InboxWithdrawDiscard": isWithdrawn}, 200, "InboxWithdrawDiscard " + id, record("staff:second", "kontor.withdraw-discard", "payment-1", "done")},
		"approval":            {f.second, discards + "/approve", "", approval, 200, "InboxUnholdEmpty gateway.v1 payment-1", record("staff:second", "kontor.discard", "payment-1", "done")},
		"same person":         {f.first, discards + "/approve", "", approval, 403, "InboxRequested " + id, record("staff:first", "kontor.discard", "payment-1", "refused")},
		"person of a partner": {partner, discards + "/approve", "", approval, 403, "InboxRequested " + id, record("partner:second", "kontor.discard", "payment-1", "refused")},
		"key that is no text": {f.first, event + "/release", "", odd, 200, "InboxRelease gateway.v1 a\xff\x00b", record("staff:first", "kontor.release", "a\uFFFD\uFFFDb", "done")},
	} {
		f.database.set(test.answers)
		f.database.take()
		answer := f.call(test.person, "POST", test.address, test.body)
		if answer.status != test.status || test.status == 200 && answer.text != `{"event":"gateway.v1/3/41"}` {
			t.Errorf("%s: the answer is %d %s", name, answer.status, answer.text)
		}
		received := f.database.take()
		if len(received) < 4 || received[0] != "begin read write" {
			t.Errorf("%s: the database received %q", name, received)
			continue
		}
		last := received[len(received)-3:]
		if last[0] != test.change || !strings.HasPrefix(last[1], test.record) || last[2] != "commit" {
			t.Errorf("%s: the database received %q, want %q and %q", name, received, test.change, test.record)
		}
	}
}

func TestListener(t *testing.T) {
	f := open(t)
	weak := f.id.Client(service)
	weak.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	if _, err := f.client(weak).Get("https://" + service + "/"); err == nil {
		t.Error("a client with a weaker group was served")
	}
	next := f.id.Client(service)
	next.GetClientCertificate, next.NextProtos = nil, []string{"h2"}
	address := f.server.listener.Addr().String()
	if conn, err := tls.Dial("tcp", address, next); err == nil {
		conn.Close()
		t.Error("a client that knows HTTP/2 alone was served")
	}

	r, err := http.NewRequestWithContext(t.Context(), "GET", "https://"+service+bankA+"/held", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", strings.Repeat("x", largestHead+8<<10))
	answer, err := f.http.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	answer.Body.Close()
	if answer.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("a head above the limit got %d", answer.StatusCode)
	}

	f.http.CloseIdleConnections()
	dial := func() *tls.Conn {
		config := f.id.Client(service)
		config.GetClientCertificate = nil
		conn, err := tls.Dial("tcp", address, config)
		if err != nil {
			return nil
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	for f.server.open.Load() != 0 {
		time.Sleep(time.Millisecond)
	}
	var conns []*tls.Conn
	for range openConnections {
		conn := dial()
		if conn == nil {
			t.Fatalf("the connection %d was refused", len(conns)+1)
		}
		conns = append(conns, conn)
	}
	if dial() != nil {
		t.Errorf("more than %d connections are open", openConnections)
	}
	conns[0].Close()
	for f.server.open.Load() >= openConnections {
		time.Sleep(time.Millisecond)
	}
	if dial() == nil {
		t.Error("a connection was refused although another one had ended")
	}
}

// pipes is a listener whose connections lie inside a test on the simulated
// clock.
type pipes struct {
	conns  chan net.Conn
	closed chan struct{}
	close  func()
}

func (p *pipes) Accept() (net.Conn, error) {
	select {
	case conn := <-p.conns:
		return conn, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}

func (p *pipes) Close() error   { p.close(); return nil }
func (p *pipes) Addr() net.Addr { return &net.TCPAddr{} }

func TestTimeLimits(t *testing.T) {
	f := open(t)
	issued := time.Now()
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(issued))
		closed := make(chan struct{})
		listener := &pipes{conns: make(chan net.Conn), closed: closed, close: sync.OnceFunc(func() { close(closed) })}
		server := &http.Server{
			Handler: f.server.http.Handler, TLSConfig: f.id.Persons(), Protocols: f.server.http.Protocols, ErrorLog: f.server.http.ErrorLog,
			ReadHeaderTimeout: f.server.http.ReadHeaderTimeout, ReadTimeout: f.server.http.ReadTimeout,
			WriteTimeout: f.server.http.WriteTimeout, IdleTimeout: f.server.http.IdleTimeout,
		}
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			server.ServeTLS(listener, "", "")
		}()
		defer func() {
			server.Close()
			<-ended
		}()
		connect := func() net.Conn {
			client, end := net.Pipe()
			listener.conns <- end
			return client
		}
		// age returns the time after which the server closes a connection.
		age := func(conn net.Conn) time.Duration {
			begun := time.Now()
			_, _ = io.Copy(io.Discard, conn)
			return time.Since(begun)
		}
		shake := func() *tls.Conn {
			config := f.id.Client(service)
			config.GetClientCertificate = nil
			conn := tls.Client(connect(), config)
			if err := conn.Handshake(); err != nil {
				t.Fatal(err)
			}
			return conn
		}
		if got := age(connect()); got != headLimit {
			t.Errorf("a connection without a handshake was closed after %s, want %s", got, headLimit)
		}
		conn := shake()
		fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: ")
		if got := age(conn); got != headLimit {
			t.Errorf("a connection with half a head was closed after %s, want %s", got, headLimit)
		}
		conn = shake()
		fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: "+service+"\r\n\r\n")
		if got := age(conn); got != idleLimit {
			t.Errorf("an idle connection was closed after %s, want %s", got, idleLimit)
		}
	})
}

func TestRequestLimit(t *testing.T) {
	f := open(t)
	f.database.set(answers{"InboxListHeld": {Hang: true}})
	begun := time.Now()
	answer := f.call(f.first, "GET", bankA+"/held", "")
	if taken := time.Since(begun); answer.status != 500 || taken < limit || taken > 2*limit {
		t.Errorf("a statement without an end got %d after %s", answer.status, taken)
	}
	if lines := f.logs.take(t); len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["outcome"] != "failed" {
		t.Errorf("the log lines are %v", lines)
	}
}

func TestClientLeaves(t *testing.T) {
	f := open(t)
	f.call(f.first, "GET", bankA+"/held", "")
	f.database.set(answers{"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst})
	f.logs.take(t)
	f.database.take()
	wait := make(chan struct{})
	f.database.mu.Lock()
	f.database.reached, f.database.wait = make(chan struct{}, 1), wait
	f.database.mu.Unlock()

	ctx, leave := context.WithCancel(t.Context())
	r, err := http.NewRequestWithContext(ctx, "POST", "https://"+service+event+"/release", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header = f.first.Header("POST", "https://"+service+event+"/release", *f.nonce)
	left := make(chan error, 1)
	go func() {
		answer, err := f.http.Do(r)
		if err == nil {
			answer.Body.Close()
		}
		left <- err
	}()
	<-f.database.reached
	leave()
	if err := <-left; err == nil {
		t.Fatal("the client got an answer")
	}
	// The server learns from its read of the connection that the client has
	// gone.
	time.Sleep(100 * time.Millisecond)
	close(wait)
	f.stop()
	if err := <-f.ended; err != nil {
		t.Fatal(err)
	}
	if received := f.database.take(); received[len(received)-1] != "commit" {
		t.Errorf("the database received %q", received)
	}
	if lines := f.logs.take(t); len(lines) != 1 || lines[0]["outcome"] != "done" {
		t.Errorf("the log lines are %v", lines)
	}
}

func TestStop(t *testing.T) {
	f := open(t)
	f.call(f.first, "GET", bankA+"/held", "")
	f.database.set(answers{"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst})
	f.database.mu.Lock()
	f.database.reached, f.database.wait = make(chan struct{}, 1), make(chan struct{})
	f.database.mu.Unlock()
	answer := make(chan response, 1)
	go func() { answer <- f.send(f.first, "POST", event+"/release", event+"/release", "") }()
	<-f.database.reached
	f.stop()
	select {
	case err := <-f.ended:
		t.Fatalf("the server ended with %v while a request was in hand", err)
	case <-time.After(100 * time.Millisecond):
	}
	if conn, err := net.Dial("tcp", f.server.listener.Addr().String()); err == nil {
		conn.Close()
		t.Error("a stopping server accepts a connection")
	}
	close(f.database.wait)
	if a := <-answer; a.status != 200 {
		t.Errorf("the request in hand got %d %s", a.status, a.text)
	}
	if err := <-f.ended; err != nil {
		t.Errorf("Run returned %v", err)
	}
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	spans := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	t.Cleanup(func() {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})
	f := open(t)
	f.call(f.first, "GET", "/unknown", "")
	f.logs.take(t)
	spans.Reset()

	held := answers{
		"InboxListHeld":  {Rows: [][]any{listed(41, false, at, int64(1), discardID, "secret grounds", "staff:first", at)}},
		"InboxHeldEvent": found, "InboxLock": isHeld, "InboxFirst": isFirst, "InboxRequestDiscard": one, "InboxRequested": isRequested,
	}
	// recorded are the traces that the audit records name.
	var recorded []string
	broken := answers{"InboxFind": {Code: "42501", Message: "secret"}}
	for _, step := range []struct {
		answers               answers
		method, address, body string
		want                  map[string]any
	}{
		{held, "GET", bankA + "/held", "", map[string]any{"level": "INFO", "action": "held", "outcome": "done"}},
		{held, "POST", event + "/discard", `{"grounds": "secret grounds"}`, map[string]any{"level": "INFO", "action": "request", "outcome": "done", "event": "gateway.v1/3/41"}},
		{held, "POST", bankA + "/discards/" + requestID + "/approve", "", map[string]any{"level": "WARN", "action": "approve", "outcome": "denied", "event": "gateway.v1/3/41", "discard": requestID}},
		{held, "GET", bankA + "/held?after=x", "", map[string]any{"level": "INFO", "action": "held", "outcome": "invalid"}},
		{nil, "POST", event + "/release", "", map[string]any{"level": "INFO", "action": "release", "outcome": "invalid", "event": "gateway.v1/3/41"}},
		{answers{"InboxHeldEvent": found, "InboxLock": isReleased}, "POST", event + "/release", "", map[string]any{"level": "INFO", "action": "release", "outcome": "conflict", "event": "gateway.v1/3/41"}},
		{answers{"InboxFind": {Code: "57P01", Fatal: true}}, "GET", event, "", map[string]any{"level": "ERROR", "action": "show", "outcome": "unavailable", "event": "gateway.v1/3/41", "cause": "database"}},
		{broken, "GET", event, "", map[string]any{"level": "ERROR", "action": "show", "outcome": "failed", "event": "gateway.v1/3/41", "cause": "42501"}},
	} {
		f.database.set(step.answers)
		f.database.take()
		f.call(f.first, step.method, step.address, step.body)
		for _, line := range f.database.take() {
			if strings.HasPrefix(line, "AuditRecord") {
				recorded = append(recorded, line[strings.LastIndex(line, " ")+1:])
			}
		}
		lines := f.logs.take(t)
		if len(lines) != 1 {
			t.Fatalf("%s %s wrote the lines %v", step.method, step.address, lines)
		}
		line := lines[0]
		if seconds, ok := line["seconds"].(float64); !ok || seconds <= 0 {
			t.Errorf("the line %v has no time", line)
		}
		maps.DeleteFunc(line, func(key string, _ any) bool { return slices.Contains([]string{"time", "msg", "seconds"}, key) })
		maps.Copy(step.want, map[string]any{"person": "staff:first", "tenant": "bank-a"})
		if !reflect.DeepEqual(line, step.want) {
			t.Errorf("%s %s wrote the line\n%v\nwant\n%v", step.method, step.address, line, step.want)
		}
	}

	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, library := range metrics.ScopeMetrics {
		if library.Scope.Name != scope {
			continue
		}
		for _, metric := range library.Metrics {
			for _, p := range metric.Data.(metricdata.Histogram[float64]).DataPoints {
				counts[metric.Name+" "+p.Attributes.Encoded(attribute.DefaultEncoder())] = p.Count
			}
		}
	}
	want := map[string]uint64{}
	for _, labels := range []string{
		"action=other,outcome=invalid", "action=held,outcome=done", "action=request,outcome=done", "action=approve,outcome=denied", "action=held,outcome=invalid",
		"action=release,outcome=invalid", "action=release,outcome=conflict", "action=show,outcome=unavailable", "action=show,outcome=failed",
	} {
		want["kontor.admin.duration "+labels] = 1
	}
	if !maps.Equal(counts, want) {
		t.Errorf("the metric has the counts\n%v\nwant\n%v", counts, want)
	}

	requests := map[string]int{}
	parents := map[string]bool{}
	for _, span := range spans.GetSpans() {
		if span.Name == "admin.request" {
			if span.Parent.IsValid() {
				t.Error("a request continues a trace")
			}
			parents[span.SpanContext.SpanID().String()] = true
			recorded = slices.DeleteFunc(recorded, func(trace string) bool { return trace == span.SpanContext.TraceID().String() })
			for _, a := range span.Attributes {
				if a.Key == outcomeKey {
					requests[a.Value.AsString()]++
				}
			}
		}
	}
	if len(recorded) != 0 {
		t.Errorf("the audit records name the traces %q of no request", recorded)
	}
	if fmt.Sprint(requests) != "map[conflict:1 denied:1 done:2 failed:1 invalid:2 unavailable:1]" {
		t.Errorf("the spans have the outcomes %v", requests)
	}
	for _, span := range spans.GetSpans() {
		if strings.HasPrefix(span.Name, "db.") && !parents[span.Parent.SpanID().String()] {
			t.Errorf("the span %s lies below no request", span.Name)
		}
	}
}

func TestOpen(t *testing.T) {
	if _, err := Open(nil, nil, nil, Config{}); err == nil {
		t.Errorf("Open returned %v without the name of a service", err)
	}
}
