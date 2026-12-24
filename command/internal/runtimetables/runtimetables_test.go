package runtimetables

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"maps"
	"testing"
)

// Flyway stops at a database that has applied another content of a file, so
// a file of a released version keeps its checksum, and a change of a table
// is a new file with a new line here.
var released = map[string]string{
	"kontor/V1__outbox.sql":   "2c1edb77cc21b37aa84c42e47620acca0c44137e998d8371f11b3d2e35f48d90",
	"kontor/V2__inbox.sql":    "5bcc8c2b30ae407f11678c91501e676051bb6be9a5e7007484187c11f32a2ed6",
	"kontor/V3__job_runs.sql": "27c8589a081b0c8668886219fef9405fbe7caa42a95c8fa195e35f1e2d231b60",
	"kontor/V4__audit.sql":    "b1930181ad4902cc3715c46bedc353342395436810ccd43471767f53711ce373",
}

func TestReleasedMigrations(t *testing.T) {
	names, err := fs.Glob(migrations, "kontor/V*.sql")
	if err != nil {
		t.Fatal(err)
	}
	sums := map[string]string{}
	for _, name := range names {
		content, err := migrations.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		sums[name] = fmt.Sprintf("%x", sha256.Sum256(content))
	}
	if !maps.Equal(sums, released) {
		t.Errorf("the versioned files have the checksums %v, want %v", sums, released)
	}
}
