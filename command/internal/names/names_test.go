package names

import (
	"strings"
	"testing"
)

func TestGo(t *testing.T) {
	for name, want := range map[string]string{
		"incoming_payment_end_to_end_id": "IncomingPaymentEndToEndID",
		"id":                             "ID",
		"loan__application":              "LoanApplication",
	} {
		if got := Go(name); got != want {
			t.Errorf("%s is spelled %s, want %s", name, got, want)
		}
	}
}

func TestCheck(t *testing.T) {
	const (
		folder = "services/booking/internal/gen/"
		both   = "a.go and b.go both declare the name "
	)
	for _, test := range []struct {
		name, first, second, want string
	}{
		{"types", "type PaymentObject struct{}", "type PaymentObject string", both + "PaymentObject"},
		{"constant and function", "const getPayment = ``", "func getPayment() {}", both + "getPayment"},
		{"query and load function", "func (q *Queries) LoadPayment() {}", "func (t *Tx) LoadPayment() {}", both + "LoadPayment"},
		{"query and client", "func (q *Queries) Booking() {}", "type Tx struct { *Queries; Booking BookingClient }", both + "Booking"},
		{"client of a service queries", "type Tx struct { *Queries; Queries QueriesClient }", "", "a.go and a.go both declare the name Queries"},
		{"methods of a client", "func (c BookingClient) Get() {}", "func (c BookingClient) Get() {}", both + "Get"},
		{"functions of the business files", "type PaymentLogic interface { ApplyBooked() }", "type LoanLogic interface { ApplyBooked() }", both + "ApplyBooked"},
		{"methods of two types", "func (a A) Version() {}", "func (b *B) Version() {}", ""},
		{"function and method", "func LoadPayment() {}", "func (t *Tx) LoadPayment() {}", ""},
		{"query and package", "import \"kontor/runtime/jobs\"\nvar _ jobs.Job", "const jobs = ``", "b.go declares the name jobs of a package that a.go imports"},
		{"query and package with a version", "import \"github.com/jackc/pgx/v5\"\nvar _ pgx.Rows", "const pgx = ``", "b.go declares the name pgx of a package that a.go imports"},
		{"package in two files", "import \"context\"", "import \"context\"", ""},
		{"init", "func init() {}", "func init() {}", ""},
		{"blank name", "var _ = 1", "var _ = 2", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := Check(map[string][]byte{
				folder + "a.go":                       []byte("package gen\n" + test.first),
				folder + "b.go":                       []byte("package gen\n" + test.second),
				"services/other/internal/gen/a.go":    []byte("package gen\n" + test.first),
				"gen/payment/v1/payment.pb.go":        []byte("package paymentv1\n" + test.first),
				folder + "migrations/kontor/V1__.sql": []byte("create table"),
			})
			if test.want == "" {
				if err != nil {
					t.Error(err)
				}
				return
			}
			want := "services/booking/internal/gen: " + test.want
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("the error is %v, want %s", err, want)
			}
		})
	}
}
