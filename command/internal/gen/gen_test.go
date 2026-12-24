package gen

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"kontor/command/internal/repositories"
)

const reference = "../../../reference"

func TestMain(m *testing.M) {
	repositories.RunTool()
	m.Run()
}

// The files of the reference project are committed, so a change of a
// generator has to change them as well.
func TestReference(t *testing.T) {
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	files, unused, err := Files(root)
	if err != nil {
		t.Fatal(err)
	}
	written, removed, err := Write(root, files)
	if err != nil {
		t.Fatal(err)
	}
	if len(written) > 0 || len(removed) > 0 {
		t.Errorf("the generators change %v and remove %v, so run kontor gen in the folder reference", written, removed)
	}
	if len(unused) > 0 {
		t.Error(unused)
	}
}

func TestWrite(t *testing.T) {
	root := t.TempDir()
	for name, content := range map[string]string{
		"gen/payment/v1/payment.pb.go":                                   "old",
		"gen/payment/v1/same.pb.go":                                      "same",
		"gen/transfer/v1/removed.pb.go":                                  "old",
		"proto/payment/v1/other.proto":                                   "declared",
		"services/booking/cmd/booking/main.go":                           "old",
		"services/booking/internal/logic/oncredited.go":                  "written",
		"services/booking/internal/gen/migrations/kontor/V1__outbox.sql": "old",
		"services/booking/db/migrations/V1__booking.sql":                 "declared",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	written, removed, err := Write(root, map[string][]byte{
		"gen/payment/v1/payment.pb.go": []byte("new"),
		"gen/payment/v1/same.pb.go":    []byte("same"),
		"gen/booking/v1/events.pb.go":  []byte("first"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"gen/booking/v1/events.pb.go", "gen/payment/v1/payment.pb.go"}; !slices.Equal(written, want) {
		t.Errorf("wrote %v, want %v", written, want)
	}
	if want := []string{"gen/transfer/v1/removed.pb.go", "services/booking/internal/gen/migrations/kontor/V1__outbox.sql", "services/booking/cmd/booking/main.go"}; !slices.Equal(removed, want) {
		t.Errorf("removed %v, want %v", removed, want)
	}
	content, err := os.ReadFile(filepath.Join(root, "gen/payment/v1/payment.pb.go"))
	if err != nil || string(content) != "new" {
		t.Errorf("the changed file contains %q, %v", content, err)
	}
	for _, name := range []string{"proto/payment/v1/other.proto", "services/booking/internal/logic/oncredited.go", "services/booking/db/migrations/V1__booking.sql"} {
		if _, err := os.Stat(filepath.Join(root, name)); err != nil {
			t.Error(err)
		}
	}
}
