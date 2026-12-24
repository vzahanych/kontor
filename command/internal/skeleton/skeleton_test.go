package skeleton

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kontor/command/internal/project"
)

const (
	reference = "../../../reference"
	folder    = "services/incoming-payments/internal/logic/"
	manifest  = "services/incoming-payments/service.yaml"
)

func TestGenerate(t *testing.T) {
	remove := func(t *testing.T, root, name string) {
		if err := os.Remove(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	write := func(t *testing.T, root, name, content string) {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	replace := func(t *testing.T, root, name, old, new string) {
		content, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(content), old) {
			t.Fatalf("%s does not contain %q", name, old)
		}
		write(t, root, name, strings.Replace(string(content), old, new, 1))
	}
	const cleared = folder + "onscreeningcleared.go"
	for _, test := range []struct {
		name   string
		change func(t *testing.T, root string)
		files  []string
		unused []string
		err    string
	}{
		{
			name:   "changed function",
			change: func(t *testing.T, root string) { replace(t, root, cleared, `errors.New("`, `errors.New("now `) },
		},
		{
			name:   "removed function",
			change: func(t *testing.T, root string) { remove(t, root, cleared) },
			files:  []string{cleared},
		},
		{
			name: "renamed file",
			change: func(t *testing.T, root string) {
				if err := os.Rename(filepath.Join(root, cleared), filepath.Join(root, folder+"screening.go")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "function of a test and of another type",
			change: func(t *testing.T, root string) {
				remove(t, root, cleared)
				write(t, root, folder+"logic_test.go", "package logic\n\nfunc (l *Logic) OnScreeningCleared() {}\n")
				write(t, root, folder+"other.go", "package logic\n\ntype other struct{}\n\nfunc (o other) OnScreeningCleared() {}\n")
			},
			files: []string{cleared},
		},
		{
			name:   "file without its function",
			change: func(t *testing.T, root string) { write(t, root, cleared, "package logic\n") },
			err:    cleared + ": the file exists and the package has no function OnScreeningCleared",
		},
		{
			name:   "file that does not compile",
			change: func(t *testing.T, root string) { write(t, root, cleared, "package logic\n\nfunc (l *Logic) {") },
			err:    cleared,
		},
		{
			name: "removed declaration",
			change: func(t *testing.T, root string) {
				replace(t, root, manifest, "    - screening.v1.ScreeningCleared\n", "")
				write(t, root, folder+"helper.go", "package logic\n\nfunc (l *Logic) helper() {}\n")
			},
			unused: []string{cleared + ": no declaration demands the function OnScreeningCleared"},
		},
		{
			name: "renamed method",
			change: func(t *testing.T, root string) {
				replace(t, root, "proto/incomingpayments/v1/service.proto", "rpc ListIncomingPayments(", "rpc FindIncomingPayments(")
			},
			files:  []string{folder + "findincomingpayments.go"},
			unused: []string{folder + "listincomingpayments.go: no declaration demands the function ListIncomingPayments"},
		},
		{
			name:   "renamed job",
			change: func(t *testing.T, root string) { replace(t, root, manifest, "overdue-check", "waiting-check") },
			files:  []string{folder + "waitingcheck.go"},
			unused: []string{folder + "overduecheck.go: no declaration demands the function OverdueCheck"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
				t.Fatal(err)
			}
			test.change(t, root)
			p, err := project.Load(root)
			if err != nil {
				t.Fatal(err)
			}
			files, unused, err := Generate(p)
			if test.err != "" {
				if err == nil || !strings.Contains(err.Error(), test.err) {
					t.Errorf("the error is %v, want %s", err, test.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := slices.Sorted(maps.Keys(files)); !slices.Equal(got, test.files) {
				t.Errorf("the files are %v, want %v", got, test.files)
			}
			if !slices.Equal(unused, test.unused) {
				t.Errorf("the unused functions are %v, want %v", unused, test.unused)
			}
		})
	}
}
