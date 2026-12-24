// Package dbtest holds what a test needs to open a pool without an
// environment: a stand-in for the pooler that answers from a script.
package dbtest

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"

	"kontor/runtime/db/internal/dial"
	"kontor/runtime/identity/identitytest"
)

// Answer is what the stand-in does with one statement. The zero value
// answers it as PostgreSQL would answer a statement that succeeds.
type Answer struct {
	// Code is the error code of a refused statement, and Message its text.
	Code    string
	Message string
	// Fatal ends the session after the error, as PostgreSQL does when it
	// ends a transaction at its limit.
	Fatal bool
	// Hang leaves the statement running until a cancel request arrives.
	Hang bool
	// Drop closes the connection without an answer.
	Drop bool
	// Rows are the rows that a statement with a shape returns.
	Rows [][]any
	// Affected is the number of rows that a statement changes when it
	// returns none.
	Affected int64
}

// Statement is a statement as the stand-in received it.
type Statement struct {
	SQL  string
	Args []any
}

// Shape names the types of the parameters and of the columns of a statement
// by their OIDs. PostgreSQL derives them from the statement, which the
// stand-in does not read. Without a shape every parameter of a statement is
// a text, and a select returns one row with a column that is NULL.
type Shape struct {
	Parameters []uint32
	Columns    []uint32
}

// Login is one login at the stand-in.
type Login struct {
	Certificate string
	Parameters  map[string]string
}

// Pooler is a stand-in for PgBouncer with PostgreSQL behind it. It speaks
// the PostgreSQL protocol over a connection inside the test and answers each
// statement from a script, without running any SQL. A test changes the
// exported fields through Set while a pool is open.
type Pooler struct {
	authority *identitytest.Authority
	// issued is a time at which the certificate of the process is valid.
	// The process got it outside of the bubble, whose clock the stand-in
	// would otherwise compare it with.
	issued time.Time
	done   chan struct{}

	mu sync.Mutex
	// Script answers a statement, and Shapes holds the shape of a
	// statement under the name in its first line.
	Script func(Statement) Answer
	Shapes map[string]Shape
	// Down refuses a connection, Password asks a login for a password, and
	// Deaf ignores a cancel request.
	Down     bool
	Password bool
	Deaf     bool

	Dials     []time.Time
	Logins    []Login
	Passwords int
	Cancels   int

	statements []Statement
	sessions   map[uint32]chan struct{}
}

func NewPooler(a *identitytest.Authority, issued time.Time) *Pooler {
	return &Pooler{authority: a, issued: issued, done: make(chan struct{}), sessions: map[uint32]chan struct{}{}}
}

// Close ends the statements that still hang.
func (p *Pooler) Close() {
	close(p.done)
}

func (p *Pooler) Set(change func(*Pooler)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change(p)
}

// Context returns a context with which db.Open connects to the stand-in.
func (p *Pooler) Context(ctx context.Context) context.Context {
	return dial.With(ctx, p.dial)
}

// Sent returns the statements that the stand-in has received and forgets
// them. A statement is its text without the line that names it, followed by
// its arguments.
func (p *Pooler) Sent() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var lines []string
	for _, s := range p.statements {
		line := cmp.Or(body(s.SQL), s.SQL)
		if len(s.Args) > 0 {
			line += fmt.Sprint(" ", readable(s.Args))
		}
		lines = append(lines, line)
	}
	p.statements = nil
	return lines
}

// readable returns an argument with every byte string as a text.
func readable(argument any) any {
	switch argument := argument.(type) {
	case []byte:
		return string(argument)
	case []any:
		texts := make([]any, len(argument))
		for i, element := range argument {
			texts[i] = readable(element)
		}
		return texts
	}
	return argument
}

func (p *Pooler) dial(context.Context, string, string) (net.Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Dials = append(p.Dials, time.Now())
	if p.Down {
		return nil, &net.OpError{Op: "dial", Net: "pipe", Err: errors.New("the stand-in is down")}
	}
	client, server := net.Pipe()
	go p.serve(server)
	return client, nil
}

// Name returns the name that the first line of a statement gives it.
func Name(sql string) string {
	named, _ := strings.CutPrefix(sql, "-- name: ")
	name, _, _ := strings.Cut(named, " ")
	return name
}

// body returns a statement without the line that names it.
func body(sql string) string {
	if strings.HasPrefix(sql, "--") {
		_, sql, _ = strings.Cut(sql, "\n")
	}
	return sql
}

func keyword(sql string) string {
	word, _, _ := strings.Cut(body(sql), " ")
	return word
}

// shape returns the shape of a statement. A statement without one has a
// text for each parameter, one column for each setting of the settings
// statement and one column for another select.
func (p *Pooler) shape(sql string) (shape Shape, declared bool) {
	p.mu.Lock()
	shape, declared = p.Shapes[Name(sql)]
	p.mu.Unlock()
	if declared {
		return shape, true
	}
	columns := strings.Count(sql, "set_config(")
	if columns == 0 && keyword(sql) == "select" {
		columns = 1
	}
	for range strings.Count(sql, "$") {
		shape.Parameters = append(shape.Parameters, pgtype.TextOID)
	}
	for range columns {
		shape.Columns = append(shape.Columns, pgtype.TextOID)
	}
	return shape, false
}

func description(shape Shape) pgproto3.BackendMessage {
	if len(shape.Columns) == 0 {
		return &pgproto3.NoData{}
	}
	fields := make([]pgproto3.FieldDescription, len(shape.Columns))
	for i, oid := range shape.Columns {
		fields[i] = pgproto3.FieldDescription{Name: []byte("value"), DataTypeOID: oid, DataTypeSize: -1, TypeModifier: -1}
	}
	return &pgproto3.RowDescription{Fields: fields}
}

// format returns the format of the value at a position. A message names no
// format when every value is a text, one for all values or one for each.
func format(codes []int16, position int) int16 {
	switch len(codes) {
	case 0:
		return pgtype.TextFormatCode
	case 1:
		return codes[0]
	}
	return codes[position]
}

func (p *Pooler) serve(conn net.Conn) {
	defer conn.Close()
	// The SSLRequest and its answer precede the handshake.
	var request [8]byte
	if _, err := io.ReadFull(conn, request[:]); err != nil {
		return
	}
	if _, err := conn.Write([]byte{'S'}); err != nil {
		return
	}
	secure := tls.Server(conn, &tls.Config{
		Certificates:     []tls.Certificate{p.authority.Loopback()},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
		ClientAuth:       tls.RequireAndVerifyClientCert,
		ClientCAs:        p.authority.Roots(),
		Time:             func() time.Time { return p.issued },
	})
	backend := pgproto3.NewBackend(secure, secure)
	first, err := backend.ReceiveStartupMessage()
	if err != nil {
		return
	}
	var startup *pgproto3.StartupMessage
	switch first := first.(type) {
	case *pgproto3.CancelRequest:
		p.cancel(first.ProcessID)
		return
	case *pgproto3.StartupMessage:
		startup = first
	default:
		return
	}

	p.mu.Lock()
	p.Logins = append(p.Logins, Login{Certificate: secure.ConnectionState().PeerCertificates[0].Subject.CommonName, Parameters: startup.Parameters})
	id := uint32(len(p.Logins))
	password := p.Password
	p.mu.Unlock()
	if password {
		backend.Send(&pgproto3.AuthenticationCleartextPassword{})
		backend.SetAuthType(pgproto3.AuthTypeCleartextPassword)
		if backend.Flush() != nil {
			return
		}
		if _, err := backend.Receive(); err == nil {
			p.Set(func(p *Pooler) { p.Passwords++ })
		}
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.BackendKeyData{ProcessID: id, SecretKey: []byte{0, 0, 0, 1}})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if backend.Flush() != nil {
		return
	}

	session := &session{pooler: p, id: id, backend: backend, types: pgtype.NewMap(), status: 'I'}
	prepared := map[string]string{}
	var bound Statement
	var results []int16
	// After an error PostgreSQL skips the messages up to the next Sync.
	skip := false
	for {
		message, err := backend.Receive()
		if err != nil {
			return
		}
		switch message := message.(type) {
		case *pgproto3.Terminate:
			return
		case *pgproto3.Query:
			if shape, _ := p.shape(message.String); len(shape.Columns) > 0 {
				backend.Send(description(shape))
			}
			if _, alive := session.execute(Statement{SQL: message.String}, nil); !alive {
				return
			}
			backend.Send(&pgproto3.ReadyForQuery{TxStatus: session.status})
			if backend.Flush() != nil {
				return
			}
		case *pgproto3.Sync:
			skip = false
			backend.Send(&pgproto3.ReadyForQuery{TxStatus: session.status})
			if backend.Flush() != nil {
				return
			}
		case *pgproto3.Parse:
			if !skip {
				prepared[message.Name] = message.Query
				backend.Send(&pgproto3.ParseComplete{})
			}
		case *pgproto3.Describe:
			if skip {
				continue
			}
			sql := bound.SQL
			if message.ObjectType == 'S' {
				sql = prepared[message.Name]
			}
			shape, _ := p.shape(sql)
			if message.ObjectType == 'S' {
				backend.Send(&pgproto3.ParameterDescription{ParameterOIDs: shape.Parameters})
			}
			backend.Send(description(shape))
		case *pgproto3.Bind:
			if skip {
				continue
			}
			bound = Statement{SQL: prepared[message.PreparedStatement]}
			shape, declared := p.shape(bound.SQL)
			for i, parameter := range message.Parameters {
				if !declared {
					bound.Args = append(bound.Args, string(parameter))
					continue
				}
				bound.Args = append(bound.Args, session.decode(shape.Parameters[i], format(message.ParameterFormatCodes, i), parameter))
			}
			results = message.ResultFormatCodes
			backend.Send(&pgproto3.BindComplete{})
		case *pgproto3.Execute:
			if skip {
				continue
			}
			failed, alive := session.execute(bound, results)
			if !alive {
				return
			}
			skip = failed
		case *pgproto3.Close:
			if !skip {
				backend.Send(&pgproto3.CloseComplete{})
			}
		}
	}
}

func (p *Pooler) cancel(id uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Cancels++
	if hanging, ok := p.sessions[id]; ok && !p.Deaf {
		close(hanging)
		delete(p.sessions, id)
	}
}

type session struct {
	pooler  *Pooler
	id      uint32
	backend *pgproto3.Backend
	types   *pgtype.Map
	status  byte
}

// decode returns the argument of a statement as the Go value of its type.
func (s *session) decode(oid uint32, format int16, argument []byte) any {
	if argument == nil {
		return nil
	}
	kind, ok := s.types.TypeForOID(oid)
	if !ok {
		panic(fmt.Sprintf("dbtest: the type %d is unknown", oid))
	}
	value, err := kind.Codec.DecodeValue(s.types, oid, format, argument)
	if err != nil {
		panic(err)
	}
	return value
}

// execute answers one statement. It reports whether the statement failed
// and whether the session continues.
func (s *session) execute(st Statement, formats []int16) (failed, alive bool) {
	p := s.pooler
	p.mu.Lock()
	p.statements = append(p.statements, st)
	script := p.Script
	p.mu.Unlock()
	var a Answer
	if script != nil {
		a = script(st)
	}
	if a.Hang {
		hanging := make(chan struct{})
		p.Set(func(p *Pooler) { p.sessions[s.id] = hanging })
		select {
		case <-hanging:
			a = Answer{Code: "57014"}
		case <-p.done:
			return true, false
		}
	}
	if a.Drop {
		return true, false
	}
	if a.Code != "" {
		severity := "ERROR"
		if a.Fatal {
			severity = "FATAL"
		}
		s.backend.Send(&pgproto3.ErrorResponse{Severity: severity, Code: a.Code, Message: a.Message})
		if s.status == 'T' {
			s.status = 'E'
		}
		if a.Fatal {
			s.backend.Flush()
		}
		return true, !a.Fatal
	}

	shape, declared := p.shape(st.SQL)
	tag := strings.ToUpper(keyword(st.SQL))
	switch tag {
	case "":
		s.backend.Send(&pgproto3.EmptyQueryResponse{})
		return false, true
	case "BEGIN":
		s.status = 'T'
	case "COMMIT":
		if s.status == 'E' {
			tag = "ROLLBACK"
		}
		s.status = 'I'
	case "ROLLBACK":
		s.status = 'I'
	case "SELECT":
		rows := a.Rows
		if !declared {
			rows = [][]any{make([]any, len(shape.Columns))}
		}
		s.send(shape, formats, rows)
		tag = fmt.Sprint("SELECT ", len(rows))
	case "INSERT", "UPDATE", "DELETE", "WITH":
		// A statement with columns returns the rows that it changed.
		changed := a.Affected
		if len(shape.Columns) > 0 {
			s.send(shape, formats, a.Rows)
			changed = int64(len(a.Rows))
		}
		if tag == "INSERT" {
			tag = "INSERT 0"
		}
		tag = fmt.Sprint(tag, " ", changed)
	}
	s.backend.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
	return false, true
}

func (s *session) send(shape Shape, formats []int16, rows [][]any) {
	for _, row := range rows {
		values := make([][]byte, len(row))
		for i, value := range row {
			// The empty buffer keeps an empty value apart from NULL.
			encoded, err := s.types.Encode(shape.Columns[i], format(formats, i), value, []byte{})
			if err != nil {
				panic(err)
			}
			values[i] = encoded
		}
		s.backend.Send(&pgproto3.DataRow{Values: values})
	}
}
