// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package fieldcrypt

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/internal/classified"
	"kontor/runtime/internal/classified/classifiedtest"
)

const (
	bank = "bank-a"
	year = 2026
)

var both = []string{"personal", "financial"}

// keysOf returns the names of the year keys of a service for two tenants.
func keysOf(service string) []string {
	var names []string
	for _, class := range both {
		for _, tenant := range []string{bank, "bank-b"} {
			names = append(names, yearKey{service, class, tenant, year}.String())
		}
	}
	return names
}

func newVault() *identitytest.Vault {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	vault.CreateKeys(keysOf(identitytest.Service)...)
	vault.CreateKeys(keysOf("gateway")...)
	return vault
}

// client passes a request to the stand-in without a connection, which a test
// on the simulated clock needs.
func client(t *testing.T, vault *identitytest.Vault) func(context.Context, string, any, any) error {
	t.Helper()
	post := func(path, token string, request, answer any) error {
		body, err := json.Marshal(request)
		if err != nil {
			return err
		}
		r := httptest.NewRequest(http.MethodPost, "/v1/"+path, bytes.NewReader(body))
		r.Header.Set("X-Vault-Token", token)
		recorder := httptest.NewRecorder()
		vault.ServeHTTP(recorder, r)
		if recorder.Code != http.StatusOK {
			return &identity.VaultError{Path: path, Status: recorder.Code}
		}
		return json.UnmarshalRead(recorder.Body, answer)
	}
	jwt, err := os.ReadFile(identitytest.Pod(t, vault.Authority, "").Token)
	if err != nil {
		t.Fatal(err)
	}
	var login struct {
		Auth struct {
			Token string `json:"client_token"`
		} `json:"auth"`
	}
	if err := post("auth/kubernetes/login", "", map[string]string{"role": identitytest.Service, "jwt": string(jwt)}, &login); err != nil {
		t.Fatal(err)
	}
	return func(ctx context.Context, path string, request, data any) error {
		return post(path, login.Auth.Token, request, &struct {
			Data any `json:"data"`
		}{data})
	}
}

// open returns the keys of a service with the data classes.
func open(t *testing.T, vault *identitytest.Vault, service string, classes ...string) *Keys {
	t.Helper()
	k, err := newKeys(Config{Service: service, Classes: classes}, client(t, vault))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func received() proto.Message {
	return classifiedtest.Message("Received", classifiedtest.Payment)
}

func encrypt(t *testing.T, k *Keys, event proto.Message) proto.Message {
	t.Helper()
	encrypted, err := k.Encrypt(t.Context(), bank, year, event)
	if err != nil {
		t.Fatal(err)
	}
	return encrypted
}

func same(t *testing.T, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Errorf("the message is\n%s\nwant\n%s", prototext.Format(got), prototext.Format(want))
	}
}

// texts returns the content of the classified fields by their paths.
func texts(event proto.Message) map[string]string {
	values := map[string]string{}
	classified.Change(event.ProtoReflect(), func(v classified.Value) (string, error) {
		values[v.Path] = v.Text
		return v.Text, nil
	})
	return values
}

func TestEvent(t *testing.T) {
	vault := newVault()
	gateway := open(t, vault, "gateway", both...)
	event := received()
	encrypted := encrypt(t, gateway, event)
	same(t, event, received())

	stored, err := proto.Marshal(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	for _, plain := range []string{"125000", "Erika", "Bank", "three", "second", "\xff\x00"} {
		if bytes.Contains(stored, []byte(plain)) {
			t.Errorf("the stored event contains %q", plain)
		}
	}
	length := 0
	for path, text := range texts(encrypted) {
		if !strings.HasPrefix(text, "A256GCM.gateway.2026.vault:v1:") {
			t.Errorf("the value at %s is %q", path, text)
		}
		if length == 0 {
			length = len(text)
		}
		if len(text) != length {
			t.Errorf("the value at %s has %d bytes and another one %d", path, len(text), length)
		}
	}
	vault.Transit()

	if err := gateway.Decrypt(t.Context(), "gateway", bank, encrypted); err != nil {
		t.Fatal(err)
	}
	same(t, encrypted, received())
	if requests := vault.Transit(); len(requests) != 0 {
		t.Errorf("the process that encrypted the event sent %q to read it", requests)
	}

	consumer := open(t, vault, identitytest.Service, both...)
	consumed := encrypt(t, gateway, event)
	if err := consumer.Decrypt(t.Context(), "gateway", bank, consumed); err != nil {
		t.Fatal(err)
	}
	same(t, consumed, received())
	want := []string{"open gateway.financial.bank-a.2026", "open gateway.personal.bank-a.2026"}
	if requests := vault.Transit(); !slices.Equal(requests, want) {
		t.Errorf("the consumer sent %q, want %q", requests, want)
	}
}

func TestLengths(t *testing.T) {
	k := open(t, newVault(), "gateway", both...)
	for _, length := range []int{0, 1, 31, 32, 33, 64, 1000} {
		// The last byte is the one that marks the end of a content.
		text := strings.Repeat("\x80", length)
		sealed, err := k.encrypt(t.Context(), yearKey{"gateway", "personal", bank, year}, "place", text)
		if err != nil {
			t.Fatal(err)
		}
		if v, _ := parse(sealed); len(v.content) != 28+(length/32+1)*32 {
			t.Errorf("a text of %d bytes has a content of %d bytes", length, len(v.content))
		}
		if got, err := k.decrypt(t.Context(), "gateway", "personal", bank, "place", sealed); err != nil || got != text {
			t.Errorf("a text of %d bytes was read as %d bytes: %v", length, len(got), err)
		}
	}
}

func TestWithoutClassifiedField(t *testing.T) {
	vault := newVault()
	k := open(t, vault, "gateway", both...)
	event := classifiedtest.Message("Cleared", `id: "payment-1"`)
	encrypted := encrypt(t, k, event)
	if err := k.Decrypt(t.Context(), "gateway", bank, encrypted); err != nil {
		t.Fatal(err)
	}
	same(t, encrypted, event)
	if requests := vault.Transit(); len(requests) != 0 {
		t.Errorf("the package sent %q", requests)
	}
}

func TestEmptyFields(t *testing.T) {
	k := open(t, newVault(), "gateway", both...)
	event := classifiedtest.Message("Received", `id: "payment-1" payment { debtor {} }`)
	encrypted := encrypt(t, k, event)
	values := texts(encrypted)
	for _, path := range []string{"2.1", "2.3.1", "2.7"} {
		if values[path] == "" {
			t.Errorf("the empty field %s is not encrypted", path)
		}
	}
	if _, ok := values["2.8"]; ok {
		t.Error("a field that was not set is set")
	}
	if err := k.Decrypt(t.Context(), "gateway", bank, encrypted); err != nil {
		t.Fatal(err)
	}
	same(t, encrypted, event)

	// The event was recorded before the fields were added.
	if err := k.Decrypt(t.Context(), "gateway", bank, event); err != nil {
		t.Errorf("an event with empty fields: %v", err)
	}
}

// set replaces the value at a path.
func set(event proto.Message, path, text string) {
	classified.Change(event.ProtoReflect(), func(v classified.Value) (string, error) {
		if v.Path == path {
			return text, nil
		}
		return v.Text, nil
	})
}

func TestMovedValue(t *testing.T) {
	k := open(t, newVault(), "gateway", both...)
	id := received().ProtoReflect().Descriptor().Fields().ByName("id")
	for name, test := range map[string]struct {
		publisher, tenant string
		change            func(event proto.Message)
		want              error
	}{
		"another field": {change: func(event proto.Message) {
			set(event, "2.4.0.1", texts(event)["2.4.1.1"])
		}, want: errChanged},
		"another class": {change: func(event proto.Message) {
			set(event, "2.1", texts(event)["2.3.1"])
		}},
		"another object": {change: func(event proto.Message) {
			event.ProtoReflect().Set(id, protoreflect.ValueOfString("payment-2"))
		}, want: errChanged},
		"another tenant":    {tenant: "bank-b", change: func(proto.Message) {}},
		"another publisher": {publisher: identitytest.Service, change: func(proto.Message) {}},
		"plain content":     {change: func(event proto.Message) { set(event, "2.1", "999") }, want: errForm},
		"changed year": {change: func(event proto.Message) {
			set(event, "2.1", strings.Replace(texts(event)["2.1"], "2026", "2025", 1))
		}},
		"no year": {change: func(event proto.Message) {
			set(event, "2.1", strings.Replace(texts(event)["2.1"], "2026", "../2026", 1))
		}, want: errForm},
		"changed content": {change: func(event proto.Message) {
			text := []byte(texts(event)["2.1"])
			text[len(text)-10] ^= 1
			set(event, "2.1", string(text))
		}},
		"no Base64": {change: func(event proto.Message) { set(event, "2.1", texts(event)["2.1"]+"!") }, want: errForm},
	} {
		event := encrypt(t, k, received())
		test.change(event)
		err := k.Decrypt(t.Context(), orElse(test.publisher, "gateway"), orElse(test.tenant, bank), event)
		if err == nil || test.want != nil && !errors.Is(err, test.want) {
			t.Errorf("%s: the error is %v, want %v", name, err, test.want)
		}
		if _, down := errors.AsType[*runtime.Unavailable](err); down {
			t.Errorf("%s: the error %v is an outage", name, err)
		}
	}
}

func orElse(value, other string) string {
	if value == "" {
		return other
	}
	return value
}

func TestUnreadableClass(t *testing.T) {
	vault := newVault()
	event := encrypt(t, open(t, vault, "gateway", both...), received())
	vault.Transit()
	k := open(t, vault, identitytest.Service, "personal")
	amount := texts(event)["2.1"]
	if err := k.Decrypt(t.Context(), "gateway", bank, event); err != nil {
		t.Fatal(err)
	}
	if values := texts(event); values["2.1"] != amount || values["2.3.1"] != "Erika" {
		t.Errorf("the values are %q", values)
	}
	if requests, want := vault.Transit(), []string{"open gateway.personal.bank-a.2026"}; !slices.Equal(requests, want) {
		t.Errorf("the package sent %q, want %q", requests, want)
	}
	if _, err := k.Encrypt(t.Context(), bank, year, received()); err == nil {
		t.Error("the package encrypted a class that the service does not list")
	}

	message := event.ProtoReflect().Descriptor()
	payment := message.Fields().ByName("payment").Message()
	party := payment.Fields().ByName("debtor").Message()
	for _, test := range []struct {
		descriptor protoreflect.Descriptor
		want       bool
	}{
		{message, false},
		{message.Fields().ByName("id"), true},
		{message.Fields().ByName("payment"), true},
		{payment, false},
		{payment.Fields().ByName("amount"), false},
		{payment.Fields().ByName("lines"), true},
		{payment.Oneofs().ByName("_note"), true},
		{party, true},
	} {
		// The second answer for a message comes from memory.
		for range 2 {
			if got := k.ShouldValidate(nil, test.descriptor); got != test.want {
				t.Errorf("ShouldValidate(%s) = %v, want %v", test.descriptor.FullName(), got, test.want)
			}
		}
	}
}

func TestTenantName(t *testing.T) {
	vault := newVault()
	k := open(t, vault, "gateway", both...)
	event := encrypt(t, k, received())
	vault.Transit()
	for _, tenant := range []string{"", "bank.a", "../bank-a", "Bank-a", "bank-a\n", "bank a"} {
		if _, err := k.Encrypt(t.Context(), tenant, year, received()); err == nil {
			t.Errorf("the package encrypted for the tenant %q", tenant)
		}
		if err := k.Decrypt(t.Context(), "gateway", tenant, proto.Clone(event)); err == nil {
			t.Errorf("the package decrypted for the tenant %q", tenant)
		}
	}
	if requests := vault.Transit(); len(requests) != 0 {
		t.Errorf("the package sent %q", requests)
	}
}

func TestLifetimeOfDataKeys(t *testing.T) {
	vault := newVault()
	k := open(t, vault, "gateway", "personal")
	synctest.Test(t, func(t *testing.T) {
		key := yearKey{"gateway", "personal", bank, year}
		use := func() string {
			t.Helper()
			sealed, err := k.encrypt(t.Context(), key, "place", "text")
			if err != nil {
				t.Fatal(err)
			}
			return sealed
		}
		expect := func(want ...string) {
			t.Helper()
			synctest.Wait()
			if requests := vault.Transit(); !slices.Equal(requests, want) {
				t.Errorf("the package sent %q, want %q", requests, want)
			}
		}
		first := use()
		use()
		expect("create " + key.String())
		time.Sleep(lifetime - time.Second)
		use()
		expect()
		time.Sleep(time.Second)
		synctest.Wait()
		use()
		expect("create " + key.String())

		read := func() {
			t.Helper()
			if text, err := k.decrypt(t.Context(), "gateway", "personal", bank, "place", first); err != nil || text != "text" {
				t.Fatalf("the text is %q: %v", text, err)
			}
		}
		read()
		read()
		expect("open " + key.String())
		time.Sleep(lifetime)
		synctest.Wait()
		read()
		expect("open " + key.String())

		time.Sleep(lifetime)
		synctest.Wait()
		if n, m := len(k.current.entries)+k.current.used.Len(), len(k.opened.entries)+k.opened.used.Len(); n+m != 0 {
			t.Errorf("the caches hold %d and %d entries after the lifetime", n, m)
		}
	})
}

func TestOneRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCache[int]()
		calls := 0
		fetch := func(context.Context) (*dataKey, error) {
			calls++
			time.Sleep(time.Second)
			return &dataKey{wrapped: "key"}, nil
		}
		// The caller that began the request ends before the answer.
		short, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if _, err := c.get(short, 1, fetch); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the error of an ended context is %v", err)
		}
		var callers sync.WaitGroup
		for range 10 {
			callers.Go(func() {
				if data, err := c.get(t.Context(), 1, fetch); err != nil || data.wrapped != "key" {
					t.Errorf("get returned %v, %v", data, err)
				}
			})
		}
		callers.Wait()
		if calls != 1 {
			t.Errorf("the callers sent %d requests, want 1", calls)
		}

		fault := errors.New("a fault")
		for range 2 {
			if _, err := c.get(t.Context(), 2, func(context.Context) (*dataKey, error) { calls++; return nil, fault }); err != fault {
				t.Errorf("get returned %v", err)
			}
			synctest.Wait()
		}
		if calls != 3 {
			t.Errorf("a failed request was kept")
		}
	})
}

func TestFullCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCache[int]()
		for i := range cacheSize {
			c.put(i, &dataKey{})
		}
		fetched := false
		has := func(key int) bool {
			fetched = false
			if _, err := c.get(t.Context(), key, func(context.Context) (*dataKey, error) { fetched = true; return &dataKey{}, nil }); err != nil {
				t.Fatal(err)
			}
			return !fetched
		}
		if !has(0) {
			t.Error("a full cache has dropped its first key")
		}
		c.put(cacheSize, &dataKey{})
		if len(c.entries) != cacheSize || c.used.Len() != cacheSize {
			t.Errorf("the cache holds %d entries", len(c.entries))
		}
		if !has(0) {
			t.Error("the cache dropped a key that was just used")
		}
		if has(1) {
			t.Error("the cache kept the key that was not used for the longest time")
		}
	})
}

func TestErrors(t *testing.T) {
	broken := &net.OpError{Op: "read", Err: io.EOF}
	for name, test := range map[string]struct {
		status int
		err    error
		outage bool
	}{
		"broken connection":   {err: broken, outage: true},
		"sealed":              {status: http.StatusServiceUnavailable, outage: true},
		"internal error":      {status: http.StatusInternalServerError, outage: true},
		"too many requests":   {status: http.StatusTooManyRequests, outage: true},
		"missing right":       {status: http.StatusForbidden, outage: true},
		"missing or lost key": {status: http.StatusBadRequest},
	} {
		vault := newVault()
		k := open(t, vault, "gateway", both...)
		event := encrypt(t, k, received())
		// Another process does not have the data keys in memory.
		k = open(t, vault, "gateway", both...)
		vault.Answer(test.status)
		if test.err != nil {
			k.write = func(context.Context, string, any, any) error { return test.err }
		}
		_, encrypting := k.Encrypt(t.Context(), bank, year, received())
		decrypting := k.Decrypt(t.Context(), "gateway", bank, proto.Clone(event))
		for operation, err := range map[string]error{"Encrypt": encrypting, "Decrypt": decrypting} {
			down, outage := errors.AsType[*runtime.Unavailable](err)
			if err == nil || outage != test.outage || outage && down.Component != "vault" {
				t.Errorf("%s: %s returned %v, want an outage: %v", name, operation, err, test.outage)
			}
			if db.Unavailable(err) {
				t.Errorf("%s: %v is taken for an outage of the database", name, err)
			}
		}
		vault.Answer(0)
		if test.err == nil {
			if err := k.Decrypt(t.Context(), "gateway", bank, event); err != nil {
				t.Errorf("%s: a decryption afterwards: %v", name, err)
			}
		}
	}
}

func TestSlowVault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, err := newKeys(Config{Service: "gateway", Classes: both}, func(ctx context.Context, _ string, _, _ any) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, err = k.Encrypt(t.Context(), bank, year, received())
		if _, down := errors.AsType[*runtime.Unavailable](err); !down || time.Since(start) != requestLimit {
			t.Errorf("a call without an answer returned %v after %s", err, time.Since(start))
		}
	})
}

func TestDestroyedKey(t *testing.T) {
	vault := newVault()
	event := encrypt(t, open(t, vault, "gateway", both...), received())
	vault.CreateKeys(keysOf("gateway")...)
	err := open(t, vault, "gateway", both...).Decrypt(t.Context(), "gateway", bank, event)
	if refused, ok := errors.AsType[*identity.VaultError](err); !ok || refused.Status != http.StatusBadRequest {
		t.Errorf("a data key of a destroyed key was opened: %v", err)
	}
}

// amount is a type as the repositories generator writes it.
type amount string

func (v amount) Classified() (Column, string) {
	return Column{Table: "payment", Name: "amount", Class: "financial"}, string(v)
}
func (v *amount) SetClassified(s string)      { *v = amount(s) }
func (v amount) Value() (driver.Value, error) { return nil, ErrPlain }
func (v *amount) Scan(any) error              { return ErrPlain }

type debtor string

func (v debtor) Classified() (Column, string) {
	return Column{Table: "payment", Name: "debtor", Class: "personal"}, string(v)
}
func (v *debtor) SetClassified(s string) { *v = debtor(s) }

type creditor string

func (v creditor) Classified() (Column, string) {
	return Column{Table: "payment", Name: "creditor", Class: "personal"}, string(v)
}
func (v *creditor) SetClassified(s string) { *v = creditor(s) }

const (
	insert = "-- name: Insert :exec\ninsert into payment (id, amount, debtor) values ($1, $2, $3)"
	query  = "-- name: Select :many\nselect id, amount, debtor from payment"
)

var shapes = map[string]dbtest.Shape{
	"Insert": {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID, pgtype.ByteaOID}},
	"Select": {Columns: []uint32{pgtype.TextOID, pgtype.ByteaOID, pgtype.ByteaOID}},
}

const settings = `{
	"vault": {"address": %q},
	"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
	"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
	"tenants": %s
}`

func start(t *testing.T, vault *identitytest.Vault, tenants string) (*identity.Identity, identitytest.Files) {
	t.Helper()
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(settings, vault.Listen(t), tenants))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id, files
}

func TestColumns(t *testing.T) {
	vault := newVault()
	id, files := start(t, vault, `["bank-a"]`)
	standin := dbtest.NewPooler(vault.Authority, time.Now())
	t.Cleanup(standin.Close)
	var stored [][]any
	standin.Shapes = shapes
	standin.Script = func(s dbtest.Statement) dbtest.Answer {
		switch dbtest.Name(s.SQL) {
		case "Insert":
			stored = append(stored, slices.Clone(s.Args))
		case "Select":
			return dbtest.Answer{Rows: stored}
		}
		return dbtest.Answer{}
	}
	pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 1, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	k := open(t, vault, identitytest.Service, both...)
	run := func(year int, fn func(ctx context.Context, tx db.Tx) error) error {
		return pool.Write(t.Context(), db.Tenant(bank), func(ctx context.Context, tx db.Tx) error {
			return fn(ctx, k.Tx(tx, year))
		})
	}
	write := func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, insert, "payment-1", amount("125000"), debtor(""))
		return err
	}
	if err := run(year, write); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || stored[0][0] != "payment-1" {
		t.Fatalf("the table holds %v", stored)
	}
	for _, column := range stored[0][1:] {
		if text := fmt.Sprintf("%s", column); !strings.HasPrefix(text, "A256GCM.incoming-payments.2026.vault:v1:") {
			t.Errorf("the table holds %q", text)
		}
	}
	if requests, want := vault.Transit(), []string{"create incoming-payments.financial.bank-a.2026", "create incoming-payments.personal.bank-a.2026"}; !slices.Equal(requests, want) {
		t.Errorf("the statement sent %q to Vault, want %q", requests, want)
	}

	read := func(ctx context.Context, tx db.Tx) error {
		for name, scan := range map[string]func(dest ...any) error{
			"Query": func(dest ...any) error {
				rows, err := tx.Query(ctx, query)
				if err != nil {
					return err
				}
				defer rows.Close()
				if !rows.Next() {
					return errors.New("no row")
				}
				return rows.Scan(dest...)
			},
			"QueryRow": func(dest ...any) error { return tx.QueryRow(ctx, query).Scan(dest...) },
		} {
			var key string
			value, name1 := amount("before"), debtor("before")
			if err := scan(&key, &value, &name1); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if key != "payment-1" || value != "125000" || name1 != "" {
				t.Errorf("%s read %q, %q and %q", name, key, value, name1)
			}
		}
		return nil
	}
	if err := run(0, read); err != nil {
		t.Errorf("a transaction that records no event cannot read: %v", err)
	}
	err = run(0, func(ctx context.Context, tx db.Tx) error {
		return tx.QueryRow(ctx, query).Scan(new(string), new(amount), new(creditor))
	})
	if err == nil {
		t.Error("the value of another column of the same data class was read")
	}
	for name, fn := range map[string]func(ctx context.Context, tx db.Tx) error{
		"Exec": write,
		"Query": func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Query(ctx, insert, "payment-1", amount("1"), debtor(""))
			return err
		},
		"QueryRow": func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, insert, "payment-1", amount("1"), debtor("")).Scan()
		},
	} {
		if err := run(0, fn); err == nil || len(stored) != 1 {
			t.Errorf("%s wrote a classified column without an event: %v", name, err)
		}
	}
	err = pool.Write(t.Context(), db.Tenant(bank), func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, insert, "payment-1", amount("1"), amount("1"))
		return err
	})
	if !errors.Is(err, ErrPlain) || len(stored) != 1 {
		t.Errorf("a type outside of the transaction of Tx was stored: %v", err)
	}

	for name, change := range map[string]func(row []any){
		"exchanged columns": func(row []any) { row[1], row[2] = row[2], row[1] },
		"plain content":     func(row []any) { row[1] = []byte("125000") },
	} {
		row := stored[0]
		changed := slices.Clone(row)
		change(changed)
		stored[0] = changed
		if err := run(0, read); err == nil {
			t.Errorf("%s were read", name)
		}
		stored[0] = row
	}
}

func TestOpen(t *testing.T) {
	vault := newVault()
	present := time.Now().UTC().Year()
	for _, class := range both {
		vault.CreateKeys(yearKey{identitytest.Service, class, bank, present}.String())
	}
	id, files := start(t, vault, `["bank-a"]`)
	k, err := Open(t.Context(), id, Config{Service: identitytest.Service, Classes: both, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	if requests := vault.Transit(); len(requests) != 2 {
		t.Errorf("the start sent %q, want a request for each class", requests)
	}
	event, err := k.Encrypt(t.Context(), bank, present, received())
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Decrypt(t.Context(), identitytest.Service, bank, event); err != nil {
		t.Fatal(err)
	}
	same(t, event, received())
	if requests := vault.Transit(); len(requests) != 0 {
		t.Errorf("the first event sent %q", requests)
	}

	// A missing key keeps the process from becoming ready.
	vault.Answer(http.StatusBadRequest)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := Open(ctx, id, Config{Service: identitytest.Service, Classes: both, EnvironmentFile: files.Environment}); err == nil {
		t.Error("a process without keys started")
	}
}

func TestServiceWithoutClasses(t *testing.T) {
	vault := newVault()
	event := encrypt(t, open(t, vault, "gateway", both...), received())
	vault.Transit()

	id, files := start(t, vault, `["bank-a"]`)
	k, err := Open(t.Context(), id, Config{Service: identitytest.Service, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	read := proto.Clone(event)
	if err := k.Decrypt(t.Context(), "gateway", bank, read); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(read, event) || k.ShouldValidate(nil, event.ProtoReflect().Descriptor()) {
		t.Error("the classified fields are not left out")
	}
	if requests := vault.Transit(); len(requests) > 0 {
		t.Errorf("the package sent %q", requests)
	}
}

func TestRefusedConfiguration(t *testing.T) {
	vault := newVault()
	for name, test := range map[string]struct {
		tenants string
		config  Config
	}{
		"no service":     {`["bank-a"]`, Config{Classes: both}},
		"no tenant":      {`[]`, Config{Service: "gateway", Classes: both}},
		"tenant's name":  {`["bank.a"]`, Config{Service: "gateway", Classes: both}},
		"no such file":   {`["bank-a"]`, Config{Service: "gateway", Classes: both, EnvironmentFile: "none"}},
		"empty tenant":   {`[""]`, Config{Service: "gateway", Classes: both}},
		"repeated names": {`["bank-a", "bank-a"]`, Config{Service: "gateway", Classes: both}},
	} {
		id, files := start(t, vault, test.tenants)
		if test.config.EnvironmentFile == "" {
			test.config.EnvironmentFile = files.Environment
		}
		if _, err := Open(t.Context(), id, test.config); err == nil {
			t.Errorf("%s: the package started", name)
		}
	}
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(metricnoop.NewMeterProvider())
	vault := newVault()
	k := open(t, vault, "gateway", both...)
	event := encrypt(t, k, received())
	set(event, "2.1", "plain")
	k.Decrypt(t.Context(), "gateway", bank, event)
	vault.Answer(http.StatusServiceUnavailable)
	k.Encrypt(t.Context(), "bank-b", year, received())
	vault.Answer(http.StatusBadRequest)
	k.Encrypt(t.Context(), "bank-b", year, received())

	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	values := map[string]int64{}
	for _, library := range metrics.ScopeMetrics {
		for _, metric := range library.Metrics {
			name := func(attributes attribute.Set) string {
				return metric.Name + " " + attributes.Encoded(attribute.DefaultEncoder())
			}
			switch data := metric.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					values[name(p.Attributes)] = p.Value
				}
			case metricdata.Histogram[float64]:
				for _, p := range data.DataPoints {
					values[name(p.Attributes)] = int64(p.Count)
				}
			}
		}
	}
	want := map[string]int64{
		"kontor.fieldcrypt.request.duration operation=create,outcome=ok":          2,
		"kontor.fieldcrypt.request.duration operation=create,outcome=failed":      1,
		"kontor.fieldcrypt.request.duration operation=create,outcome=unavailable": 1,
		"kontor.fieldcrypt.values data_class=financial,operation=encrypt":         1,
		"kontor.fieldcrypt.values data_class=personal,operation=encrypt":          9,
		"kontor.fieldcrypt.rejected data_class=financial":                         1,
	}
	if fmt.Sprint(values) != fmt.Sprint(want) {
		t.Errorf("metrics\n%v\nwant\n%v", values, want)
	}
}
