package repositories

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kontor/command/internal/project"
)

const (
	reference = "../../../reference"
	service   = "services/incoming-payments"
	query     = service + "/db/queries/further.sql"
)

func TestMain(m *testing.M) {
	RunTool()
	m.Run()
}

// generate runs the generator on a copy of the reference project with a
// further file of queries and further classified columns.
func generate(t *testing.T, queries, columns string) (map[string][]byte, error) {
	t.Helper()
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, query), []byte(queries), 0o644); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(root, service, "service.yaml")
	manifest, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	const before = "  classified_columns:\n"
	manifest = []byte(strings.Replace(string(manifest), before, before+columns, 1))
	if err := os.WriteFile(name, manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := project.Load(root)
	if err != nil {
		t.Fatal(err)
	}

	temporary := t.TempDir()
	t.Setenv("TMPDIR", temporary)
	files, err := Generate(p)
	if left, _ := os.ReadDir(temporary); len(left) > 0 {
		t.Errorf("the generator left %v", left)
	}
	return files, err
}

func TestTypes(t *testing.T) {
	files, err := generate(t, `-- name: ReplaceAccounts :execrows
update incoming_payment set debtor_account = @debtor_account, rejection_reason = @reason, settlement_date = @day
where id = @id;

-- name: WholePayment :one
select * from incoming_payment where id = $1 and received_at > sqlc.narg(after)::timestamptz;
`, "")
	if err != nil {
		t.Fatal(err)
	}
	for name, wants := range map[string][]string{
		"further.sql.go": {
			"DebtorAccount IncomingPaymentDebtorAccount\n", "Reason        *string\n", "Day           time.Time\n",
			"After *time.Time\n", "(IncomingPayment, error)",
		},
		"models.go": {"type IncomingPayment struct", "EndToEndID      IncomingPaymentEndToEndID\n", "SettlementDate  time.Time\n"},
	} {
		for _, want := range wants {
			if content := string(files[service+"/internal/gen/"+name]); !strings.Contains(content, want) {
				t.Errorf("%s does not contain %q:\n%s", name, want, content)
			}
		}
	}
}

func TestRefusals(t *testing.T) {
	for _, test := range []struct {
		name, queries, columns string
		want                   []string
	}{
		{
			name:    "wrong queries",
			queries: "-- name: First :one\nselect amounts from incoming_payment;\n\n-- name: Second :one\nselect id from payment;\n",
			want:    []string{query + ":2:8: column \"amounts\" does not exist", query + ":5:1: relation \"payment\" does not exist"},
		},
		{
			name:    "events table",
			queries: "-- name: Events :many\nselect payload from kontor.events_payment;\n",
			want:    []string{query, `schema "kontor" does not exist`},
		},
		{
			name:    "copy",
			queries: "-- name: CopyPayments :copyfrom\ninsert into incoming_payment (id, currency) values ($1, $2);\n",
			want:    []string{service + "/db/queries: a query has one of the commands :copyfrom, "},
		},
		{
			name:    "batch",
			queries: "-- name: RemovePayments :batchexec\ndelete from incoming_payment where id = $1;\n",
			want:    []string{service + "/db/queries: a query has one of the commands :copyfrom, "},
		},
		{
			name:    "two columns with one name",
			queries: "-- name: Any :one\nselect id from incoming_payment;\n",
			columns: "    incoming.payment_amount: personal\n",
			want:    []string{service + "/service.yaml: the generated name IncomingPaymentAmount stands for the classified columns incoming.payment_amount and incoming_payment.amount"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := generate(t, test.queries, test.columns)
			if err == nil {
				t.Fatal("the queries are accepted")
			}
			for _, want := range test.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error is\n%v\nand does not contain\n%s", err, want)
				}
			}
		})
	}
}
