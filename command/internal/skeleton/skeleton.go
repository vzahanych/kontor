// Package skeleton writes the business functions that a service still lacks.
package skeleton

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"text/template"

	"kontor/command/internal/names"
	"kontor/command/internal/project"
	"kontor/command/internal/service"
)

//go:embed function.go.tmpl
var functionFile string

var functionTemplate = template.Must(template.New("function.go").Parse(functionFile))

const typeFile = `// Package logic holds the business functions of the service %s.
package logic

// Logic has the business functions as its methods.
type Logic struct{}
`

// function is a business function that the declarations of a service demand.
type function struct {
	// Kind is one of method, event, job, apply and write.
	Kind, Name string
	// State is the Go type of the state of an aggregate.
	State string
	// Message is the Go type of an event or a request, and Response the one
	// of the response. Imports holds their packages by their aliases.
	Message, Response string
	Imports           map[string]string
	// Gen is the import path of the package gen of the service.
	Gen string
}

func functions(s *service.Service) []function {
	var all []function
	for _, m := range s.Served {
		all = append(all, function{Kind: "method", Name: m.Function, Message: m.Request, Response: m.Response, Imports: m.Imports})
	}
	for _, e := range s.Consumed {
		all = append(all, function{Kind: "event", Name: e.Function, Message: e.Alias + "." + e.Message, Imports: map[string]string{e.Alias: e.Import}})
	}
	for _, j := range s.Jobs {
		all = append(all, function{Kind: "job", Name: j.Function})
	}
	for _, a := range s.Aggregates {
		for _, e := range a.Events {
			all = append(all, function{Kind: "apply", Name: "Apply" + e.Name, State: a.State, Message: a.EventsAlias + "." + e.Name, Imports: map[string]string{a.EventsAlias: a.EventsImport}})
		}
		all = append(all, function{Kind: "write", Name: "Write" + a.Name, State: a.State})
	}
	for i := range all {
		all[i].Gen = path.Join(s.Module, "services", s.Name, "internal/gen")
	}
	return all
}

// Generate returns a file for every business function that does not exist, by
// its name relative to the project, and a line for every one that no
// declaration demands any more.
func Generate(p *project.Project) (files map[string][]byte, unused []string, err error) {
	services, err := service.Of(p)
	if err != nil {
		return nil, nil, err
	}
	files = map[string][]byte{}
	var taken []error
	for _, s := range services {
		if !s.HasLogic() {
			continue
		}
		folder := path.Join("services", s.Name, "internal/logic")
		written, err := read(p.Root, folder)
		if err != nil {
			return nil, nil, err
		}
		// The developer may have moved the function away from its file and
		// left something else in it.
		create := func(function, name string, content []byte) {
			name = path.Join(folder, name)
			if written.files[name] {
				taken = append(taken, fmt.Errorf("%s: the file exists and the package has no %s, so the skeleton cannot be written", name, function))
				return
			}
			written.files[name] = true
			files[name] = content
		}
		if !written.hasType {
			create("type Logic", "logic.go", fmt.Appendf(nil, typeFile, s.Name))
		}
		for _, f := range functions(s) {
			if _, ok := written.methods[f.Name]; ok {
				delete(written.methods, f.Name)
				continue
			}
			var content bytes.Buffer
			if err := functionTemplate.Execute(&content, f); err != nil {
				return nil, nil, err
			}
			formatted, err := format.Source(content.Bytes())
			if err != nil {
				return nil, nil, err
			}
			create("function "+f.Name, strings.ToLower(f.Name)+".go", formatted)
		}
		for name, file := range written.methods {
			unused = append(unused, fmt.Sprintf("%s: no declaration demands the function %s", file, name))
		}
	}
	slices.Sort(unused)
	return files, unused, errors.Join(taken...)
}

// business is what the business files of a service contain.
type business struct {
	files   map[string]bool
	hasType bool
	// methods maps each exported method of the type Logic to its file.
	methods map[string]string
}

func read(root, folder string) (*business, error) {
	b := &business{files: map[string]bool{}, methods: map[string]string{}}
	entries, err := os.ReadDir(filepath.Join(root, folder))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	for _, entry := range entries {
		name := path.Join(folder, entry.Name())
		b.files[name] = true
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		content, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			return nil, err
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, content, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, declaration := range file.Decls {
			switch d := declaration.(type) {
			case *ast.FuncDecl:
				if names.Receiver(d) == "Logic" && d.Name.IsExported() {
					b.methods[d.Name.Name] = name
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if t, ok := spec.(*ast.TypeSpec); ok && t.Name.Name == "Logic" {
						b.hasType = true
					}
				}
			}
		}
	}
	return b, nil
}
