// Package aggregates writes for each aggregate the Go type of its state, the
// function that loads an object and the functions that record its events.
package aggregates

import (
	"bytes"
	_ "embed"
	"go/format"
	"maps"
	"path"
	"slices"
	"strings"
	"text/template"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"

	"kontor/command/internal/messages"
	"kontor/command/internal/names"
	"kontor/command/internal/project"
	"kontor/runtime/contract"
)

//go:embed aggregate.go.tmpl
var aggregateFile string

var aggregateTemplate = template.Must(template.New("aggregate.go").Parse(aggregateFile))

// Aggregate is an aggregate with the names of its generated code.
type Aggregate struct {
	// Declared is the name in the manifest, Name the one in Go, and Field the
	// beginning of the names of unexported fields.
	Declared, Name, Field string
	// State is the Go type of the state.
	State string
	// Topic is the Protocol Buffers package of the events.
	Topic string
	// Schema is the constant with the version of the contract of the events.
	Schema                    string
	EventsAlias, EventsImport string
	Events                    []Event
}

// Event is an event of an aggregate with the Go name of its key.
type Event struct {
	Name, Key string
}

// Generate returns the files by their names relative to the project.
func Generate(p *project.Project) (map[string][]byte, error) {
	var stateFiles []string
	for _, s := range p.Services {
		for _, name := range slices.Sorted(maps.Keys(s.Aggregates)) {
			stateFiles = append(stateFiles, s.StatePath(s.Aggregates[name]))
		}
	}
	if len(stateFiles) == 0 {
		return nil, nil
	}
	states, err := messages.New(p, p.States, stateFiles)
	if err != nil {
		return nil, err
	}
	files, err := messages.Write(states)
	if err != nil {
		return nil, err
	}
	aggregates, err := Of(p)
	if err != nil {
		return nil, err
	}
	for _, s := range p.Services {
		for _, a := range aggregates[s.Name] {
			var content bytes.Buffer
			if err := aggregateTemplate.Execute(&content, a); err != nil {
				return nil, err
			}
			formatted, err := format.Source(content.Bytes())
			if err != nil {
				return nil, err
			}
			files[path.Join("services", s.Name, "internal/gen", a.Declared+"_aggregate.go")] = formatted
		}
	}
	return files, nil
}

// Of returns the aggregates of each service in the order of their names.
func Of(p *project.Project) (map[string][]Aggregate, error) {
	contracts, err := messages.New(p, p.Contracts, p.ContractFiles)
	if err != nil {
		return nil, err
	}
	states, err := messages.New(p, p.States, nil)
	if err != nil {
		return nil, err
	}
	aggregates := map[string][]Aggregate{}
	for _, s := range p.Services {
		for _, declared := range slices.Sorted(maps.Keys(s.Aggregates)) {
			events := contracts.FilesByPath[strings.TrimPrefix(s.Aggregates[declared].Events, "proto/")]
			name := names.Go(declared)
			a := Aggregate{
				Declared:     declared,
				Name:         name,
				Field:        strings.ToLower(name[:1]) + name[1:],
				State:        states.FilesByPath[s.StatePath(s.Aggregates[declared])].Messages[0].GoIdent.GoName,
				Topic:        events.Proto.GetPackage(),
				Schema:       names.Schema(events.Desc.Path()),
				EventsAlias:  string(events.GoPackageName),
				EventsImport: events.GoImportPath.String(),
			}
			for _, m := range events.Messages {
				a.Events = append(a.Events, Event{m.GoIdent.GoName, keyOf(m)})
			}
			aggregates[s.Name] = append(aggregates[s.Name], a)
		}
	}
	return aggregates, nil
}

// keyOf returns the Go name of the field that holds the key of an event. The
// rules of the project ensure that it exists.
func keyOf(m *protogen.Message) string {
	key := proto.GetExtension(m.Desc.Options(), contract.E_Key).(string)
	i := slices.IndexFunc(m.Fields, func(f *protogen.Field) bool { return string(f.Desc.Name()) == key })
	return m.Fields[i].GoName
}
