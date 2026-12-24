package classified_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime/internal/classified"
	"kontor/runtime/internal/classified/classifiedtest"
)

func TestChange(t *testing.T) {
	m := classifiedtest.Message("Received", classifiedtest.Payment)
	var seen []string
	err := classified.Change(m, func(v classified.Value) (string, error) {
		seen = append(seen, v.Path+" "+v.Class+" "+v.Text)
		return strings.ToUpper(v.Text), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"2.1 financial 125000",
		"2.3.1 personal Erika",
		"2.3.2.1 personal Bank",
		"2.4.0.1 personal one",
		"2.4.1.1 personal two",
		`2.5."a.1".1 personal three`,
		"2.6.0 personal first",
		"2.6.1 personal second",
		"2.7 personal \xff\x00",
		"2.8 personal ",
	}
	if !slices.Equal(seen, want) {
		t.Errorf("the values are\n%q\nwant\n%q", seen, want)
	}
	changed := strings.NewReplacer("Erika", "ERIKA", "Bank", "BANK", "one", "ONE", "two", "TWO", "three", "THREE",
		"first", "FIRST", "second", "SECOND", "\\xff", "\\xef\\xbf\\xbd").Replace(classifiedtest.Payment)
	if want := classifiedtest.Message("Received", changed); !proto.Equal(m, want) {
		t.Errorf("the message is\n%s\nwant\n%s", prototext.Format(m), prototext.Format(want))
	}
}

func TestChangeLeavesOut(t *testing.T) {
	for name, m := range map[string]proto.Message{
		"unset field with presence": classifiedtest.Message("Received", `payment { amount: "1" }`),
		"no nested message":         classifiedtest.Message("Received", `id: "payment-1"`),
		"no classified field":       classifiedtest.Message("Cleared", `id: "payment-1"`),
	} {
		var paths []string
		if err := classified.Change(m.ProtoReflect(), func(v classified.Value) (string, error) {
			paths = append(paths, v.Path)
			return v.Text, nil
		}); err != nil {
			t.Fatal(err)
		}
		// The empty document has no presence and is changed like any other.
		want := []string(nil)
		if name == "unset field with presence" {
			want = []string{"2.1", "2.7"}
		}
		if !slices.Equal(paths, want) {
			t.Errorf("%s: the paths are %q, want %q", name, paths, want)
		}
	}
}

func TestChangeError(t *testing.T) {
	fault := errors.New("a fault")
	for _, path := range []string{"2.1", "2.3.2.1", "2.4.1.1", `2.5."a.1".1`, "2.6.1", "2.7"} {
		err := classified.Change(classifiedtest.Message("Received", classifiedtest.Payment), func(v classified.Value) (string, error) {
			if v.Path == path {
				return "", fault
			}
			return v.Text, nil
		})
		if !errors.Is(err, fault) || !strings.Contains(err.Error(), "the field test.v1.") {
			t.Errorf("the error at %s is %v", path, err)
		}
	}
}

func TestContains(t *testing.T) {
	for _, test := range []struct {
		message protoreflect.Name
		classes []string
		want    bool
	}{
		{"Received", []string{"personal", "financial"}, false},
		{"Received", []string{"personal"}, true},
		{"Party", []string{"personal"}, false},
		{"Party", nil, true},
		{"Cleared", nil, false},
	} {
		m := classifiedtest.Message(test.message, "")
		if got := classified.Contains(m.Descriptor(), test.classes); got != test.want {
			t.Errorf("Contains(%s, %v) = %v, want %v", test.message, test.classes, got, test.want)
		}
	}
}

func TestRedact(t *testing.T) {
	m := classifiedtest.Message("Received", classifiedtest.Payment)
	want := classifiedtest.Message("Received", `
id: "payment-1"
payment {
  amount: "[financial]"
  currency: "EUR"
  debtor { name: "[personal]" agent { name: "[personal]" } }
  parties { name: "[personal]" }
  parties { name: "[personal]" }
  roles { key: "a.1" value { name: "[personal]" } }
  lines: "[personal]"
  lines: "[personal]"
  note: "[personal]"
}
`)
	if got := classified.Redact(m); !proto.Equal(got, want) {
		t.Errorf("the message is\n%s\nwant\n%s", prototext.Format(got), prototext.Format(want))
	}
	if !proto.Equal(m, classifiedtest.Message("Received", classifiedtest.Payment)) {
		t.Error("the redaction changed the message itself")
	}
}
