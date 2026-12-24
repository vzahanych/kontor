// Package service writes the code that connects the business files of a
// service with the runtime library, and the program of the service.
package service

import (
	"bytes"
	_ "embed"
	"fmt"
	"go/format"
	"maps"
	"path"
	"slices"
	"strings"
	"text/template"
	"time"

	"google.golang.org/protobuf/compiler/protogen"

	"kontor/command/internal/aggregates"
	"kontor/command/internal/messages"
	"kontor/command/internal/names"
	"kontor/command/internal/project"
)

//go:embed service.go.tmpl
var serviceFile string

//go:embed main.go.tmpl
var mainFile string

var (
	serviceTemplate = template.Must(template.New("service.go").Parse(serviceFile))
	mainTemplate    = template.Must(template.New("main.go").Parse(mainFile))
)

// Service is a service with the names of its generated code.
type Service struct {
	*project.Service
	Module     string
	Aggregates []aggregates.Aggregate
	// Served are the RPC methods of the service.
	Served []Method
	// Called are the services whose methods the service calls.
	Called []Client
	// Consumed are the consumed events in the order of the manifest.
	Consumed []Event
	Jobs     []Job
	// Published are the topics of the service.
	Published []string
}

// Event is a consumed event. Alias and Import name the Go package of its
// contract.
type Event struct {
	Function, Message string
	Alias, Import     string
	Topic, Publisher  string
}

// Method is an RPC method. Imports holds the Go packages of its request and
// its response by their aliases.
type Method struct {
	// Name is the name by which the package rpc knows the method.
	Function, Name    string
	Request, Response string
	Imports           map[string]string
	// Callers are the services that may call the method.
	Callers []string
}

// Client is a called service with the methods that the caller declares.
type Client struct {
	// Service is the name in the manifest, Name the one in Go, and Field the
	// beginning of the name of an unexported field.
	Service, Name, Field string
	Methods              []Method
}

type Job struct {
	project.Job
	Function string
}

// Interval returns the Go expression of the interval in the largest unit of
// the manifest that divides it.
func (j Job) Interval() string {
	switch {
	case j.Every%time.Hour == 0:
		return fmt.Sprintf("%d * time.Hour", j.Every/time.Hour)
	case j.Every%time.Minute == 0:
		return fmt.Sprintf("%d * time.Minute", j.Every/time.Minute)
	}
	return fmt.Sprintf("%d * time.Second", j.Every/time.Second)
}

// HasLogic reports whether the service has a business function.
func (s *Service) HasLogic() bool {
	return len(s.Aggregates) > 0 || s.HasRole()
}

// HasMessages reports whether the service validates messages.
func (s *Service) HasMessages() bool {
	return len(s.Aggregates) > 0 || len(s.Consumed) > 0 || len(s.Served) > 0
}

// HasRole reports whether a role of the service calls a business function.
func (s *Service) HasRole() bool {
	return len(s.Served) > 0 || len(s.Consumed) > 0 || len(s.Jobs) > 0
}

// Roles returns the roles of the program as its usage names them. Each
// service with a database has a relay, which seals its audit records, and jobs,
// which verify them. A service that consumes events has the role admin for the
// events that it could not handle.
func (s *Service) Roles() string {
	var roles []string
	if len(s.Served) > 0 {
		roles = append(roles, "api")
	}
	if len(s.Consumed) > 0 {
		roles = append(roles, "consumer")
	}
	roles = append(roles, "relay", "jobs")
	if len(s.Consumed) > 0 {
		roles = append(roles, "admin")
	}
	return strings.Join(roles, "|")
}

// Topics returns the consumed events by their topics.
func (s *Service) Topics() map[string][]Event {
	topics := map[string][]Event{}
	for _, e := range s.Consumed {
		topics[e.Topic] = append(topics[e.Topic], e)
	}
	return topics
}

// Contracts returns the import paths of the contracts by their aliases.
func (s *Service) Contracts() map[string]string {
	imports := map[string]string{}
	for _, a := range s.Aggregates {
		imports[a.EventsAlias] = a.EventsImport
	}
	for _, e := range s.Consumed {
		imports[e.Alias] = e.Import
	}
	for _, m := range s.Served {
		maps.Copy(imports, m.Imports)
	}
	for _, c := range s.Called {
		for _, m := range c.Methods {
			maps.Copy(imports, m.Imports)
		}
	}
	return imports
}

// Of returns the services that are built. The manifest of any other service
// only declares its contracts.
func Of(p *project.Project) ([]*Service, error) {
	declared, err := aggregates.Of(p)
	if err != nil {
		return nil, err
	}
	contracts, err := messages.New(p, p.Contracts, p.ContractFiles)
	if err != nil {
		return nil, err
	}
	publishers := map[string]string{}
	events := map[string]Event{}
	for _, s := range p.Services {
		for _, name := range s.Contracts.Publishes {
			publishers[strings.TrimPrefix(name, "proto/")] = s.Name
		}
	}
	for name, publisher := range publishers {
		file := contracts.FilesByPath[name]
		for _, m := range file.Messages {
			events[string(m.Desc.FullName())] = eventOf(file, m, publisher)
		}
	}

	callers := map[string][]string{}
	for _, s := range p.Services {
		for _, name := range s.Contracts.Calls {
			callers[name] = append(callers[name], s.Name)
		}
	}
	// aliases maps the import path of a Go package to its name.
	aliases := map[protogen.GoImportPath]string{}
	for _, file := range contracts.Files {
		aliases[file.GoImportPath] = string(file.GoPackageName)
	}
	served := map[string][]Method{}
	methods := map[string]Method{}
	servers := map[string]string{}
	for _, s := range p.Services {
		for _, name := range s.Contracts.RPC {
			for _, declared := range contracts.FilesByPath[strings.TrimPrefix(name, "proto/")].Services {
				for _, m := range declared.Methods {
					full := string(m.Desc.FullName())
					methods[full] = methodOf(m, aliases, callers[full])
					servers[full] = s.Name
					served[s.Name] = append(served[s.Name], methods[full])
				}
			}
		}
	}

	var services []*Service
	for _, s := range p.Services {
		if s.Resources == nil {
			continue
		}
		built := &Service{Service: s, Module: p.Module, Aggregates: declared[s.Name], Served: served[s.Name]}
		for _, name := range s.Contracts.Calls {
			i := slices.IndexFunc(built.Called, func(c Client) bool { return c.Service == servers[name] })
			if i < 0 {
				i = len(built.Called)
				built.Called = append(built.Called, clientOf(servers[name]))
			}
			built.Called[i].Methods = append(built.Called[i].Methods, methods[name])
		}
		for _, name := range s.Contracts.Consumes {
			built.Consumed = append(built.Consumed, events[name])
		}
		for _, job := range s.Jobs {
			built.Jobs = append(built.Jobs, Job{job, goName(job.Name)})
		}
		for _, name := range s.Contracts.Publishes {
			built.Published = append(built.Published, contracts.FilesByPath[strings.TrimPrefix(name, "proto/")].Proto.GetPackage())
		}
		slices.Sort(built.Published)
		services = append(services, built)
	}
	return services, nil
}

func eventOf(file *protogen.File, m *protogen.Message, publisher string) Event {
	topic := file.Proto.GetPackage()
	return Event{
		Function:  versioned("On"+m.GoIdent.GoName, topic),
		Message:   m.GoIdent.GoName,
		Alias:     string(file.GoPackageName),
		Import:    file.GoImportPath.String(),
		Topic:     topic,
		Publisher: publisher,
	}
}

func methodOf(m *protogen.Method, aliases map[protogen.GoImportPath]string, callers []string) Method {
	request, response := m.Input.GoIdent, m.Output.GoIdent
	service := m.Desc.Parent()
	return Method{
		Function: versioned(m.GoName, string(service.ParentFile().Package())),
		Name:     string(service.FullName()) + "/" + string(m.Desc.Name()),
		Request:  aliases[request.GoImportPath] + "." + request.GoName,
		Response: aliases[response.GoImportPath] + "." + response.GoName,
		Imports: map[string]string{
			aliases[request.GoImportPath]:  request.GoImportPath.String(),
			aliases[response.GoImportPath]: response.GoImportPath.String(),
		},
		Callers: callers,
	}
}

func clientOf(service string) Client {
	name := goName(service)
	return Client{Service: service, Name: name, Field: strings.ToLower(name[:1]) + name[1:]}
}

// goName spells the name of a service or a job in Go.
func goName(name string) string {
	return names.Go(strings.ReplaceAll(name, "-", "_"))
}

// versioned adds the version of a package of contracts to the name of a
// function from version 2 on.
func versioned(function, contract string) string {
	if _, version, _ := strings.CutLast(contract, "."); version != "v1" {
		return function + strings.ToUpper(version)
	}
	return function
}

// Generate returns the files by their names relative to the project.
func Generate(p *project.Project) (map[string][]byte, error) {
	services, err := Of(p)
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	for _, s := range services {
		if s.HasLogic() {
			files[path.Join("services", s.Name, "internal/gen/service.go")], err = execute(serviceTemplate, s)
			if err != nil {
				return nil, err
			}
		}
		if s.Database.Name != "" {
			files[path.Join("services", s.Name, "cmd", s.Name, "main.go")], err = execute(mainTemplate, s)
			if err != nil {
				return nil, err
			}
		}
	}
	return files, nil
}

func execute(t *template.Template, s *Service) ([]byte, error) {
	var content bytes.Buffer
	if err := t.Execute(&content, s); err != nil {
		return nil, err
	}
	return format.Source(content.Bytes())
}
