package project

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const reference = "../../../reference"

const manifest = "services/incoming-payments/service.yaml"

func TestRules(t *testing.T) {
	tests := []struct {
		name, file, old, new string
		want                 []string
	}{
		{
			name: "unknown key", file: manifest,
			old: "retention_years: 10", new: "retention: 10",
			want: []string{manifest + ": additional properties 'retention' not allowed"},
		},
		{
			name: "two places that the schema refuses", file: manifest,
			old: "  min: 2\n  max: 6", new: "  min: 0\n  max: six",
			want: []string{manifest + ": scaling: min: ", manifest + ": scaling: max: "},
		},
		{
			name: "key that is no text", file: manifest,
			old: "retention_years: 10", new: "10: 10",
			want: []string{manifest + ": "},
		},
		{
			name: "name of the folder", file: "services/booking/service.yaml",
			old: "service: booking", new: "service: ledger",
			want: []string{"services/booking/service.yaml: the service ledger lies in the folder booking"},
		},
		{
			name: "missing contract file", file: manifest,
			old: "rpc: [proto/incomingpayments/v1/service.proto]", new: "rpc: [proto/incomingpayments/v1/server.proto]",
			want: []string{manifest + ": ", "proto/incomingpayments/v1/server.proto"},
		},
		{
			name: "aggregate without a query", file: "services/screening/service.yaml",
			old: "contracts:\n", new: "aggregates:\n  review: {events: proto/screening/v1/events.proto, state: state/review.proto}\ntopics:\n  screening.v1: {partitions: 1}\ndatabase: {name: screening, pool: 1}\nretention_years: 10\nresources: {size: s}\nscaling: {min: 1, max: 1}\ndata_classes: [personal]\ncontracts:\n",
			want: []string{
				"services/screening/service.yaml: the service has an aggregate or an RPC method and no query in services/screening/db/queries",
				"services/screening/state/review.proto",
			},
		},
		{
			name: "interval of 31 days", file: manifest,
			old: "every: 1m", new: "every: 744h",
			want: []string{manifest + ": the interval of the job overdue-check is longer than 30 days"},
		},
		{
			name: "events without a database", file: "services/screening/service.yaml",
			old: "contracts:\n", new: "resources: {size: s}\nscaling: {min: 1, max: 1}\ncontracts:\n",
			want: []string{"services/screening/service.yaml: a service with events or RPC methods needs a database"},
		},
		{
			name: "contract that does not compile", file: "proto/transfer/v1/transfer.proto",
			old: "Party sender = 5", new: "Person sender = 5",
			want: []string{"transfer/v1/transfer.proto:", "Person"},
		},
		{
			name: "contract that imports a state", file: "proto/booking/v1/events.proto",
			old: `import "payment/v1/payment.proto";`, new: "import \"payment/v1/payment.proto\";\nimport \"incoming-payments/state/payment.proto\";",
			want: []string{"booking/v1/events.proto:", "incoming-payments/state/payment.proto"},
		},
		{
			name: "file with two publishers", file: "services/booking/service.yaml",
			old: "proto/booking/v1/events.proto", new: "proto/booking/v1/events.proto, proto/gateway/v1/events.proto",
			want: []string{"services/gateway/service.yaml: the service booking publishes proto/gateway/v1/events.proto as well"},
		},
		{
			name: "event without a key", file: "proto/gateway/v1/events.proto",
			old: "message ReturnMessageSent {\n  option (kontor.v1.key) = \"transfer_id\";", new: "message ReturnMessageSent {",
			want: []string{"proto/gateway/v1/events.proto: the event ReturnMessageSent has no option key"},
		},
		{
			name: "key that is no field", file: "proto/gateway/v1/events.proto",
			old: "message ReturnMessageSent {\n  option (kontor.v1.key) = \"transfer_id\";", new: "message ReturnMessageSent {\n  option (kontor.v1.key) = \"payment\";",
			want: []string{"proto/gateway/v1/events.proto: the key payment of the event ReturnMessageSent is not a field of the type string"},
		},
		{
			name: "key that is no string", file: "proto/gateway/v1/events.proto",
			old: "message ReturnMessageSent {\n  option (kontor.v1.key) = \"transfer_id\";", new: "message ReturnMessageSent {\n  option (kontor.v1.key) = \"sent_at\";",
			want: []string{"the key sent_at of the event ReturnMessageSent is not a field of the type string"},
		},
		{
			name: "classified number", file: "proto/transfer/v1/transfer.proto",
			old: "message Party {", new: "message Party {\n  int64 number = 7 [(kontor.v1.data_class) = DATA_CLASS_PERSONAL];",
			want: []string{"proto/transfer/v1/transfer.proto: the field transfer.v1.Party.number has a data class and the type int64, which is neither string nor bytes"},
		},
		{
			name: "consumed event that nobody publishes", file: manifest,
			old: "booking.v1.CreditBooked", new: "booking.v1.CreditPosted",
			want: []string{manifest + ": no service of the project publishes the event booking.v1.CreditPosted"},
		},
		{
			name: "two events with one name", file: "proto/booking/v1/events.proto",
			old: "message CreditBooked {", new: "message ScreeningCleared {\n  option (kontor.v1.key) = \"id\";\n  string id = 1;\n}\n\nmessage CreditBooked {",
			want: []string{"proto/screening/v1/events.proto: the package booking has an event with the name ScreeningCleared as well"},
		},
		{
			name: "events that the service does not publish", file: manifest,
			old: "events: proto/incomingpayments/v1/events.proto", new: "events: proto/booking/v1/events.proto",
			want: []string{manifest + ": publishes does not list proto/booking/v1/events.proto, the events of the aggregate payment"},
		},
		{
			name: "two aggregates with the same events", file: manifest,
			old: "aggregates:\n", new: "aggregates:\n  credit:\n    events: proto/incomingpayments/v1/events.proto\n    state: state/payment.proto\n",
			want: []string{manifest + ": the aggregates credit and payment have the same events"},
		},
		{
			name: "state with two messages", file: "services/incoming-payments/state/payment.proto",
			old: "message Payment {", new: "message Other {}\n\nmessage Payment {",
			want: []string{"services/incoming-payments/state/payment.proto: the state of the aggregate payment has 2 messages and not one"},
		},
		{
			name: "class that the service may not read", file: manifest,
			old: "data_classes: [personal, financial]", new: "data_classes: [personal]",
			want: []string{
				manifest + ": the event incomingpayments.v1.IncomingPaymentReceived has a field of the class financial, which data_classes does not list",
				manifest + ": the method incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment has a field of the class financial, which data_classes does not list",
				manifest + ": the column incoming_payment.amount has the class financial, which data_classes does not list",
			},
		},
		{
			name: "message of any type", file: "proto/booking/v1/events.proto",
			old: "import \"payment/v1/payment.proto\";", new: "import \"google/protobuf/any.proto\";\nimport \"payment/v1/payment.proto\";\n\nmessage Detail {\n  google.protobuf.Any content = 1;\n}",
			want: []string{
				"proto/booking/v1/events.proto: the field booking.v1.Detail.content has the type google.protobuf.Any, which hides the data classes of its content",
				"proto/booking/v1/events.proto: the event Detail has no option key",
			},
		},
		{
			name: "classified key", file: "proto/booking/v1/events.proto",
			old: "message CreditBooked {", new: "message AccountOpened {\n  option (kontor.v1.key) = \"account\";\n  string account = 1 [(kontor.v1.data_class) = DATA_CLASS_PERSONAL];\n}\n\nmessage CreditBooked {",
			want: []string{"proto/booking/v1/events.proto: the key account of the event AccountOpened has a data class"},
		},
		{
			name: "methods with two servers", file: "services/screening/service.yaml",
			old: "contracts:\n", new: "contracts:\n  rpc: [proto/incomingpayments/v1/service.proto]\n",
			want: []string{"services/screening/service.yaml: the service incoming-payments lists proto/incomingpayments/v1/service.proto under rpc as well"},
		},
		{
			name: "contract without a method", file: "services/screening/service.yaml",
			old: "contracts:\n", new: "contracts:\n  rpc: [proto/payment/v1/payment.proto]\n",
			want: []string{"proto/payment/v1/payment.proto: the contract has no RPC method"},
		},
		{
			name: "methods without a query", file: "services/screening/service.yaml",
			old: "contracts:\n", new: "resources: {size: s}\nscaling: {min: 1, max: 1}\ncontracts:\n  rpc: [proto/payment/v1/payment.proto]\n",
			want: []string{"services/screening/service.yaml: the service has an aggregate or an RPC method and no query in services/screening/db/queries"},
		},
		{
			name: "streaming method", file: "proto/incomingpayments/v1/service.proto",
			old: "returns (ListIncomingPaymentsResponse)", new: "returns (stream ListIncomingPaymentsResponse)",
			want: []string{"proto/incomingpayments/v1/service.proto: the method incomingpayments.v1.IncomingPaymentsService.ListIncomingPayments streams"},
		},
		{
			name: "called method that nobody serves", file: "services/gateway/service.yaml",
			old: "IncomingPaymentsService.GetIncomingPayment", new: "IncomingPaymentsService.FindIncomingPayment",
			want: []string{"services/gateway/service.yaml: no other service of the project serves the method incomingpayments.v1.IncomingPaymentsService.FindIncomingPayment"},
		},
		{
			name: "called method of the service itself", file: manifest,
			old: "contracts:\n", new: "contracts:\n  calls: [incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment]\n",
			want: []string{manifest + ": no other service of the project serves the method incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment"},
		},
		{
			name: "response with a class that the caller may not read", file: "services/gateway/service.yaml",
			old: "contracts:\n", new: "database: {name: gateway, pool: 1}\nretention_years: 10\nresources: {size: s}\nscaling: {min: 1, max: 1}\ndata_classes: [personal]\ncontracts:\n",
			want: []string{"services/gateway/service.yaml: the response of the method incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment has a field of the class financial, which data_classes does not list"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(root, test.file)
			content, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Count(string(content), test.old) != 1 {
				t.Fatalf("%s does not contain %q once", test.file, test.old)
			}
			if err := os.WriteFile(path, []byte(strings.Replace(string(content), test.old, test.new, 1)), 0o644); err != nil {
				t.Fatal(err)
			}

			_, err = Load(root)
			if err == nil {
				t.Fatal("the project loads")
			}
			for _, want := range test.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error is\n%v\nand does not contain\n%s", err, want)
				}
			}
			t.Log(err)
		})
	}
}

func TestNameOfAnOperatorInterface(t *testing.T) {
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(root, "services/booking-admin")
	if err := os.Mkdir(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "service.yaml"), []byte("apiVersion: kontor/v1\nservice: booking-admin\ncontracts:\n  consumes: [booking.v1.CreditBooked]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Load(root)
	if want := "services/booking-admin/service.yaml: the name of a service cannot end with -admin"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("the error is %v, want %q", err, want)
	}
}

func TestNewVersionOfAnEvent(t *testing.T) {
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(root, "proto/screening/v1/events.proto"))
	if err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(root, "proto/screening/v2")
	if err := os.Mkdir(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	second := strings.Replace(string(content), "package screening.v1;", "package screening.v2;", 1)
	if err := os.WriteFile(filepath.Join(folder, "events.proto"), []byte(second), 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "services/screening/service.yaml")
	content, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	both := strings.Replace(string(content), "[proto/screening/v1/events.proto]", "[proto/screening/v1/events.proto, proto/screening/v2/events.proto]", 1)
	if err := os.WriteFile(path, []byte(both), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(root); err != nil {
		t.Fatal(err)
	}
}
