package fieldcrypt

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"kontor/runtime/db"
)

// ErrPlain is the error of a classified value that reaches the database
// without the transaction of Tx.
var ErrPlain = errors.New("fieldcrypt: a classified value outside of the transaction of Tx")

// Column is a classified column and its data class.
type Column struct {
	Table, Name, Class string
}

func (c Column) place() string {
	return c.Table + "." + c.Name
}

// The generated type of a classified column has the method of argument, and a
// pointer to it both methods of destination.
type argument interface {
	Classified() (Column, string)
}

type destination interface {
	argument
	SetClassified(string)
}

type transaction struct {
	db.Tx
	keys *Keys
	year int
}

func (t transaction) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	args, err := t.encrypt(ctx, args)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return t.Tx.Exec(ctx, sql, args...)
}

func (t transaction) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	args, err := t.encrypt(ctx, args)
	if err != nil {
		return nil, err
	}
	result, err := t.Tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return rows{result, ctx, t}, nil
}

func (t transaction) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	args, err := t.encrypt(ctx, args)
	if err != nil {
		return failed{err}
	}
	return row{t.Tx.QueryRow(ctx, sql, args...), ctx, t}
}

// encrypt returns the arguments of a statement with the classified ones
// encrypted.
func (t transaction) encrypt(ctx context.Context, args []any) ([]any, error) {
	encrypted := make([]any, len(args))
	for i, arg := range args {
		encrypted[i] = arg
		plain, ok := arg.(argument)
		if !ok {
			continue
		}
		column, text := plain.Classified()
		if t.year == 0 {
			return nil, fmt.Errorf("fieldcrypt: the column %s is written while no event is recorded", column.place())
		}
		value, err := t.keys.encrypt(ctx, yearKey{t.keys.service, column.Class, t.Tenant(), t.year}, column.place(), text)
		if err != nil {
			return nil, fmt.Errorf("fieldcrypt: the column %s: %w", column.place(), err)
		}
		encrypted[i] = []byte(value)
	}
	return encrypted, nil
}

// scan reads a row and decrypts its classified columns.
func (t transaction) scan(ctx context.Context, row pgx.Row, dest []any) error {
	read := make([]any, len(dest))
	for i, d := range dest {
		read[i] = d
		if _, ok := d.(destination); ok {
			read[i] = new([]byte)
		}
	}
	if err := row.Scan(read...); err != nil {
		return err
	}
	for i, d := range dest {
		target, ok := d.(destination)
		if !ok {
			continue
		}
		column, _ := target.Classified()
		text, err := t.keys.decrypt(ctx, t.keys.service, column.Class, t.Tenant(), column.place(), string(*read[i].(*[]byte)))
		if err != nil {
			return fmt.Errorf("fieldcrypt: the column %s: %w", column.place(), err)
		}
		target.SetClassified(text)
	}
	return nil
}

type rows struct {
	pgx.Rows
	ctx context.Context
	tx  transaction
}

func (r rows) Scan(dest ...any) error {
	return r.tx.scan(r.ctx, r.Rows, dest)
}

type row struct {
	pgx.Row
	ctx context.Context
	tx  transaction
}

func (r row) Scan(dest ...any) error {
	return r.tx.scan(r.ctx, r.Row, dest)
}

// failed is the row of a statement that was not sent.
type failed struct {
	err error
}

func (f failed) Scan(...any) error {
	return f.err
}
