// Package names spells the names of the generated Go code and finds the ones
// that collide.
package names

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path"
	"slices"
	"strings"
)

// Go spells a declared name in the way in which sqlc spells the names of
// tables and columns.
func Go(name string) string {
	var spelled strings.Builder
	for word := range strings.SplitSeq(name, "_") {
		if word == "id" {
			spelled.WriteString("ID")
		} else if word != "" {
			spelled.WriteString(strings.ToUpper(word[:1]) + word[1:])
		}
	}
	return spelled.String()
}

// Schema returns the name of the constant with the version of a contract file.
func Schema(file string) string {
	return Go(strings.TrimSuffix(path.Base(file), ".proto")) + "Schema"
}

// Check reports every name that two files of a generated package gen declare,
// or one file twice.
func Check(files map[string][]byte) error {
	declared := map[string]string{}
	// imported maps the name of an imported package to a file that uses it.
	imported := map[string]string{}
	var broken []error
	for _, name := range slices.Sorted(maps.Keys(files)) {
		folder, base := path.Split(name)
		if !strings.HasSuffix(folder, "/internal/gen/") || !strings.HasSuffix(base, ".go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, files[name], parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			imported[folder+packageOf(spec)] = base
		}
		for _, declaration := range file.Decls {
			for _, d := range declarations(declaration) {
				if other, ok := declared[folder+d.space+d.name]; ok {
					broken = append(broken, fmt.Errorf("%s: %s and %s both declare the name %s", strings.TrimSuffix(folder, "/"), other, base, d.name))
					continue
				}
				declared[folder+d.space+d.name] = base
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(imported)) {
		if other, ok := declared[name]; ok {
			folder, short := path.Split(name)
			broken = append(broken, fmt.Errorf("%s: %s declares the name %s of a package that %s imports", strings.TrimSuffix(folder, "/"), other, short, imported[name]))
		}
	}
	return errors.Join(broken...)
}

// packageOf returns the name by which a file calls an imported package. The
// generated files name every package whose name does not follow from its path.
func packageOf(spec *ast.ImportSpec) string {
	if spec.Name != nil {
		return spec.Name.Name
	}
	folder, name := path.Split(strings.Trim(spec.Path.Value, `"`))
	if strings.Trim(name, "0123456789") == "v" {
		return path.Base(folder)
	}
	return name
}

// declared is a name in the space in which it has to be unique. The space of
// the names of the package is empty.
type declared struct {
	space, name string
}

func declarations(declaration ast.Decl) []declared {
	var found []declared
	switch d := declaration.(type) {
	case *ast.FuncDecl:
		if d.Recv == nil {
			// A package can have several functions init.
			if d.Name.Name == "init" {
				return nil
			}
			return []declared{{"", d.Name.Name}}
		}
		receiver := Receiver(d)
		// Tx embeds Queries, so a method of Tx would hide the query function
		// with the same name.
		if receiver == "Queries" {
			receiver = "Tx"
		}
		return []declared{{receiver + ".", d.Name.Name}}
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				found = append(found, declared{"", s.Name.Name})
				// A field of Tx would hide a query function as well.
				if t, ok := s.Type.(*ast.StructType); ok && s.Name.Name == "Tx" {
					for _, field := range t.Fields.List {
						if len(field.Names) == 0 {
							found = append(found, declared{"Tx.", "Queries"})
						}
						for _, name := range field.Names {
							found = append(found, declared{"Tx.", name.Name})
						}
					}
				}
				// The type Logic of the business files has the methods of all
				// these interfaces.
				if i, ok := s.Type.(*ast.InterfaceType); ok && strings.HasSuffix(s.Name.Name, "Logic") {
					for _, method := range i.Methods.List {
						for _, name := range method.Names {
							found = append(found, declared{"Logic.", name.Name})
						}
					}
				}
			case *ast.ValueSpec:
				for _, name := range s.Names {
					if name.Name != "_" {
						found = append(found, declared{"", name.Name})
					}
				}
			}
		}
	}
	return found
}

// Receiver returns the name of the type of which d is a method, and an empty
// name for a function.
func Receiver(d *ast.FuncDecl) string {
	if d.Recv == nil {
		return ""
	}
	t := d.Recv.List[0].Type
	if pointer, ok := t.(*ast.StarExpr); ok {
		t = pointer.X
	}
	if name, ok := t.(*ast.Ident); ok {
		return name.Name
	}
	return ""
}
