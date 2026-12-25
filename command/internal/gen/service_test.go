package gen

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The reference service has every kind of declaration, so services that lack
// some are compiled here.
func TestServicesCompile(t *testing.T) {
	const (
		head = "apiVersion: kontor/v1\nservice: %s\nresources: {size: s}\nscaling: {min: 1, max: 1}\nretention_years: 10\n" +
			"database: {name: other, pool: 2}\n"
		event = "syntax = \"proto3\";\npackage ledger.v2;\nimport \"kontor/v1/options.proto\";\n" +
			"message AccountOpened {\n  option (kontor.v1.key) = \"account_id\";\n  string account_id = 1;\n}\n"
		methods = "syntax = \"proto3\";\npackage ledger.v2;\nimport \"google/protobuf/empty.proto\";\n" +
			"service LedgerService {\n  rpc GetAccount(GetAccountRequest) returns (GetAccountResponse);\n" +
			"  rpc CountAccounts(google.protobuf.Empty) returns (GetAccountResponse);\n}\n" +
			"message GetAccountRequest {}\nmessage GetAccountResponse {}\n"
		times = "syntax = \"proto3\";\npackage clock.v1;\nimport \"google/protobuf/empty.proto\";\nimport \"google/protobuf/timestamp.proto\";\n" +
			"service ClockService {\n  rpc GetTime(google.protobuf.Empty) returns (google.protobuf.Timestamp);\n}\n"
	)
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"proto/ledger/v2/events.proto":               event,
		"proto/ledger/v2/service.proto":              methods,
		"proto/clock/v1/service.proto":               times,
		"services/clock/db/migrations/V1__clock.sql": "create table clock (tenant_id text not null, id text not null);\n",
		"services/clock/db/queries/clock.sql":        "-- name: ListClocks :many\nselect id from clock;\n",
		"services/entry/state/account.proto":         "syntax = \"proto3\";\npackage entry.state;\nmessage Account {}\n",
		"services/entry/db/migrations/V1__entry.sql": "create table entry (tenant_id text not null, id text not null);\n",
		"services/entry/db/queries/entry.sql":        "-- name: InsertEntry :exec\ninsert into entry (tenant_id, id) values ($1, $2);\n",
	}
	services := map[string]string{
		"clock": "contracts: {rpc: [proto/clock/v1/service.proto]}\n",
		"entry": "contracts: {rpc: [proto/ledger/v2/service.proto], publishes: [proto/ledger/v2/events.proto]}\ntopics: {ledger.v2: {partitions: 1}}\n" +
			"aggregates: {account: {events: proto/ledger/v2/events.proto, state: state/account.proto}}\n",
		"reader": "contracts: {consumes: [ledger.v2.AccountOpened, gateway.v1.IncomingTransferReceived], calls: [ledger.v2.LedgerService.GetAccount]}\ndata_classes: [personal]\n",
		"timer": "contracts: {calls: [ledger.v2.LedgerService.GetAccount, incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment, ledger.v2.LedgerService.CountAccounts]}\n" +
			"data_classes: [personal, financial]\njobs: [{name: close-day, every: 24h}, {name: poll, every: 90s}]\n",
	}
	for name, content := range services {
		files["services/"+name+"/service.yaml"] = strings.Replace(head, "%s", name, 1) + content
	}
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	output, _, err := Files(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Write(root, output); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"services/reader/internal/logic/onaccountopenedv2.go": "OnAccountOpenedV2(ctx context.Context, tx *gen.Tx, e *ledgerv2.AccountOpened) error",
		"services/timer/internal/gen/service.go":              `{Name: "poll", Every: 90 * time.Second,`,
		"services/timer/cmd/timer/main.go":                    `" relay|jobs"`,
		"services/reader/cmd/reader/main.go":                  `" consumer|relay|jobs|admin"`,
		"services/entry/cmd/entry/main.go":                    `Aggregates: []string{"account"},`,
		"services/clock/cmd/clock/main.go":                    `" api|relay|jobs"`,
		"services/entry/internal/gen/service.go":              `query(s, "ledger.v2.LedgerService/GetAccount", []string{"reader", "timer"}, s.logic.GetAccountV2)`,
		"services/incoming-payments/internal/gen/service.go":  `"incomingpayments.v1.IncomingPaymentsService/GetIncomingPayment", []string{"gateway", "timer"}, `,
		"services/reader/internal/gen/service.go":             "func (c EntryClient) GetAccountV2(ctx context.Context, req *ledgerv2.GetAccountRequest) (*ledgerv2.GetAccountResponse, error)",
		"services/clock/internal/logic/gettime.go":            "GetTime(ctx context.Context, q *gen.Queries, req *emptypb.Empty) (*timestamppb.Timestamp, error)",
	} {
		if !strings.Contains(string(output[name]), want) {
			t.Errorf("%s does not contain %s", name, want)
		}
	}

	// A client has the methods that its service declares and no other.
	if strings.Contains(string(output["services/reader/internal/gen/service.go"]), "CountAccounts") {
		t.Error("the service reader can call a method that it does not declare")
	}

	useRuntime(t, root)
	runGo(t, root, "vet", "./services/clock/...", "./services/entry/...", "./services/reader/...", "./services/timer/...")
}

// A product that shares nothing with the reference project shows that the
// generators assume nothing about the subject of a project.
func TestOtherProduct(t *testing.T) {
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS("testdata/card-control")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		content, err := os.ReadFile(filepath.Join(reference, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGo(t, root, "mod", "edit", "-module", "card-control")
	useRuntime(t, root)

	output, unused, err := Files(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(unused) > 0 {
		t.Error(unused)
	}
	for name, content := range output {
		if strings.Contains(strings.ToLower(name+string(content)), "payment") {
			t.Errorf("%s names a payment", name)
		}
	}
	if _, _, err := Write(root, output); err != nil {
		t.Fatal(err)
	}
	runGo(t, root, "vet", "./...")
}

func useRuntime(t *testing.T, root string) {
	t.Helper()
	runtime, err := filepath.Abs("../../../runtime")
	if err != nil {
		t.Fatal(err)
	}
	runGo(t, root, "mod", "edit", "-replace", "kontor/runtime="+runtime)
}

func runGo(t *testing.T, root string, arguments ...string) {
	t.Helper()
	command := exec.Command("go", arguments...)
	command.Dir = root
	command.Env = append(os.Environ(), "GOWORK=off")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("go %s: %s", arguments[0], output)
	}
}
