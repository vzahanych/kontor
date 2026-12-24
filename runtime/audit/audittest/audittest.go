// Package audittest holds what a test needs to answer the statement of an
// audit record with the stand-in for the pooler.
package audittest

import (
	"github.com/jackc/pgx/v5/pgtype"

	"kontor/runtime/db/dbtest"
)

// Record is the shape of the statement AuditRecord.
var Record = dbtest.Shape{Parameters: []uint32{
	pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
	pgtype.TextOID, pgtype.Int8OID, pgtype.ByteaOID, pgtype.TextOID, pgtype.TextOID,
}}
