// Package inboxtest holds what a test needs to answer the statements of the
// inbox with the stand-in for the pooler.
package inboxtest

import (
	"github.com/jackc/pgx/v5/pgtype"

	"kontor/runtime/db/dbtest"
)

var (
	record = []uint32{
		pgtype.TextOID, pgtype.TextOID, pgtype.ByteaOID, pgtype.Int4OID, pgtype.Int8OID,
		pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TextOID,
	}
	// Shapes holds the shapes of the statements of the package inbox.
	Shapes = map[string]dbtest.Shape{
		"InboxAccept": {Parameters: []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.ByteaOID}, Columns: []uint32{pgtype.BoolOID, pgtype.BoolOID}},
		"InboxQueue": {Parameters: []uint32{
			pgtype.TextOID, pgtype.ByteaOID, pgtype.Int4OID, pgtype.Int8OID, pgtype.TextOID,
			pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID,
		}},
		"InboxRefuse":     {Parameters: record},
		"InboxRefuseHeld": {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID, pgtype.Int4OID, pgtype.Int8OID, pgtype.TextOID}},
		"InboxHold":       {Parameters: record},
		"InboxHoldAgain":  {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID, pgtype.TextOID, pgtype.Int4OID, pgtype.Int8OID}},
		"InboxRelease":    {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID}},
		"InboxReleased":   {Parameters: []uint32{pgtype.Int8OID}, Columns: []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.ByteaOID}},
		"InboxLock":       {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID}, Columns: []uint32{pgtype.BoolOID}},
		"InboxTake": {
			Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID},
			Columns:    []uint32{pgtype.Int4OID, pgtype.Int8OID, pgtype.TextOID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID},
		},
		"InboxUnhold": {Parameters: []uint32{pgtype.TextOID, pgtype.ByteaOID}},
		"InboxUnreadable": {Parameters: []uint32{
			pgtype.TextOID, pgtype.Int4OID, pgtype.Int8OID, pgtype.ByteaOID,
			pgtype.ByteaArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TextOID,
		}},
		"InboxPrune": {Parameters: []uint32{pgtype.Float8OID, pgtype.Int8OID}},
	}
)
