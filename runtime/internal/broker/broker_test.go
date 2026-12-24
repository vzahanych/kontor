package broker

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAddress(t *testing.T) {
	file := filepath.Join(t.TempDir(), "environment.json")
	tests := []struct{ content, want string }{
		{`{"broker": {"bootstrap": "kafka.platform.svc:9093"}}`, "kafka.platform.svc:9093"},
		{`{"broker": {"bootstrap": "kafka.platform.svc"}}`, ""},
		{`{`, ""},
		{`{"broker": {}}`, ""},
	}
	for _, test := range tests {
		if err := os.WriteFile(file, []byte(test.content), 0o600); err != nil {
			t.Fatal(err)
		}
		if address, err := Address(file); address != test.want || (err == nil) != (test.want != "") {
			t.Errorf("the settings %s give the broker %q: %v", test.content, address, err)
		}
	}
}
