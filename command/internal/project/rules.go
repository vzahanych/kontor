package project

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime/contract"
)

// rules collects the broken rules of a project.
type rules struct {
	broken []error
}

func (r *rules) add(format string, args ...any) {
	r.broken = append(r.broken, fmt.Errorf(format, args...))
}

func check(services []*Service, contractFiles []string, contracts, states *compiled) error {
	r := &rules{}
	for _, name := range contractFiles {
		r.checkClasses("proto/"+name, file(contracts, name).Messages())
	}
	published := r.checkPublished(services, contracts)
	r.checkConsumed(services, published)
	r.checkCalled(services, r.checkServed(services, contracts))
	r.checkAggregates(services, states)
	for _, s := range services {
		// The operator interface of a service is reached under the name of
		// the service with this ending.
		if strings.HasSuffix(s.Name, "-admin") {
			r.add("%s: the name of a service cannot end with -admin", s.manifest())
		}
		if s.Resources != nil && s.Database.Name == "" && len(s.Contracts.Publishes)+len(s.Contracts.Consumes)+len(s.Contracts.RPC) > 0 {
			r.add("%s: a service with events or RPC methods needs a database", s.manifest())
		}
		for _, job := range s.Jobs {
			// The package jobs refuses a longer interval at the start.
			if job.Every > 30*24*time.Hour {
				r.add("%s: the interval of the job %s is longer than 30 days", s.manifest(), job.Name)
			}
		}
		for _, column := range slices.Sorted(maps.Keys(s.Database.ClassifiedColumns)) {
			if class := s.Database.ClassifiedColumns[column]; !slices.Contains(s.DataClasses, class) {
				r.add("%s: the column %s has the class %s, which data_classes does not list", s.manifest(), column, class)
			}
		}
	}
	return errors.Join(r.broken...)
}

// file returns a file that the compilation is known to contain.
func file(c *compiled, name string) protoreflect.FileDescriptor {
	descriptor, err := c.files.FindFileByPath(name)
	if err != nil {
		panic(err)
	}
	return descriptor
}

func (r *rules) checkClasses(name string, messages protoreflect.MessageDescriptors) {
	for i := range messages.Len() {
		m := messages.Get(i)
		for j := range m.Fields().Len() {
			field := m.Fields().Get(j)
			// The package fieldcrypt cannot see a classified field in the
			// bytes of an Any, so it would be stored unencrypted.
			if field.Message() != nil && field.Message().FullName() == "google.protobuf.Any" {
				r.add("%s: the field %s has the type google.protobuf.Any, which hides the data classes of its content", name, field.FullName())
			}
			if classOf(field) == "" {
				continue
			}
			if kind := field.Kind(); kind != protoreflect.StringKind && kind != protoreflect.BytesKind {
				r.add("%s: the field %s has a data class and the type %s, which is neither string nor bytes", name, field.FullName(), kind)
			}
		}
		r.checkClasses(name, m.Messages())
	}
}

// checkPublished returns the names of all published events.
func (r *rules) checkPublished(services []*Service, contracts *compiled) map[string]bool {
	published := map[string]bool{}
	publishers := map[string]string{}
	// owners maps the name of an event to its package without the version.
	owners := map[string]string{}
	for _, s := range services {
		for _, name := range s.Contracts.Publishes {
			if other, ok := publishers[name]; ok {
				r.add("%s: the service %s publishes %s as well", s.manifest(), other, name)
				continue
			}
			publishers[name] = s.Name

			events := file(contracts, strings.TrimPrefix(name, "proto/"))
			owner, _, _ := strings.CutLast(string(events.Package()), ".")
			for i := range events.Messages().Len() {
				event := events.Messages().Get(i)
				published[string(event.FullName())] = true
				r.checkKey(name, event)
				// A service without resources is not built yet, and its
				// manifest cannot list data classes.
				if s.Resources != nil {
					for _, class := range unlistedClasses(s, event) {
						r.add("%s: the event %s has a field of the class %s, which data_classes does not list", s.manifest(), event.FullName(), class)
					}
				}
				short := string(event.Name())
				if other, ok := owners[short]; ok && other != owner {
					r.add("%s: the package %s has an event with the name %s as well", name, other, short)
				}
				owners[short] = owner
			}
		}
	}
	return published
}

func (r *rules) checkKey(name string, event protoreflect.MessageDescriptor) {
	key := proto.GetExtension(event.Options(), contract.E_Key).(string)
	if key == "" {
		r.add("%s: the event %s has no option key", name, event.Name())
		return
	}
	field := event.Fields().ByName(protoreflect.Name(key))
	if field == nil || field.Kind() != protoreflect.StringKind || field.IsList() {
		r.add("%s: the key %s of the event %s is not a field of the type string", name, key, event.Name())
		return
	}
	// The broker and the events table hold the key unencrypted.
	if classOf(field) != "" {
		r.add("%s: the key %s of the event %s has a data class", name, key, event.Name())
	}
}

// classOf returns the data class of a field as a manifest names it. It is
// empty for a field without one.
func classOf(field protoreflect.FieldDescriptor) string {
	if !proto.HasExtension(field.Options(), contract.E_DataClass) {
		return ""
	}
	class := proto.GetExtension(field.Options(), contract.E_DataClass).(contract.DataClass)
	return strings.ToLower(strings.TrimPrefix(class.String(), "DATA_CLASS_"))
}

// unlistedClasses returns the data classes of the messages that the manifest
// of s does not list.
func unlistedClasses(s *Service, messages ...protoreflect.MessageDescriptor) []string {
	seen := map[protoreflect.FullName]bool{}
	missing := map[string]bool{}
	var visit func(protoreflect.MessageDescriptor)
	visit = func(m protoreflect.MessageDescriptor) {
		if seen[m.FullName()] {
			return
		}
		seen[m.FullName()] = true
		for i := range m.Fields().Len() {
			field := m.Fields().Get(i)
			if class := classOf(field); class != "" && !slices.Contains(s.DataClasses, class) {
				missing[class] = true
			}
			if field.Message() != nil {
				visit(field.Message())
			}
		}
	}
	for _, m := range messages {
		visit(m)
	}
	return slices.Sorted(maps.Keys(missing))
}

// checkConsumed is the check "Event publishers".
func (r *rules) checkConsumed(services []*Service, published map[string]bool) {
	for _, s := range services {
		for _, event := range s.Contracts.Consumes {
			if !published[event] {
				r.add("%s: no service of the project publishes the event %s", s.manifest(), event)
			}
		}
	}
}

// served is an RPC method with the service that serves it.
type served struct {
	service string
	method  protoreflect.MethodDescriptor
}

// checkServed returns the RPC methods of all services by their full names.
func (r *rules) checkServed(services []*Service, contracts *compiled) map[string]served {
	methods := map[string]served{}
	servers := map[string]string{}
	for _, s := range services {
		for _, name := range s.Contracts.RPC {
			if other, ok := servers[name]; ok {
				r.add("%s: the service %s lists %s under rpc as well", s.manifest(), other, name)
				continue
			}
			servers[name] = s.Name

			declared := methodsOf(file(contracts, strings.TrimPrefix(name, "proto/")))
			// The package rpc refuses to start without a method.
			if len(declared) == 0 {
				r.add("%s: the contract has no RPC method", name)
			}
			for _, m := range declared {
				methods[string(m.FullName())] = served{s.Name, m}
				if m.IsStreamingClient() || m.IsStreamingServer() {
					r.add("%s: the method %s streams, and a business function answers within one transaction", name, m.FullName())
				}
				if s.Resources == nil {
					continue
				}
				for _, class := range unlistedClasses(s, m.Input(), m.Output()) {
					r.add("%s: the method %s has a field of the class %s, which data_classes does not list", s.manifest(), m.FullName(), class)
				}
			}
		}
	}
	return methods
}

func methodsOf(file protoreflect.FileDescriptor) []protoreflect.MethodDescriptor {
	var methods []protoreflect.MethodDescriptor
	for i := range file.Services().Len() {
		service := file.Services().Get(i)
		for j := range service.Methods().Len() {
			methods = append(methods, service.Methods().Get(j))
		}
	}
	return methods
}

func (r *rules) checkCalled(services []*Service, methods map[string]served) {
	for _, s := range services {
		for _, name := range s.Contracts.Calls {
			called, ok := methods[name]
			if !ok || called.service == s.Name {
				r.add("%s: no other service of the project serves the method %s", s.manifest(), name)
				continue
			}
			if s.Resources == nil {
				continue
			}
			// The caller receives the fields in plain form.
			for _, class := range unlistedClasses(s, called.method.Output()) {
				r.add("%s: the response of the method %s has a field of the class %s, which data_classes does not list", s.manifest(), name, class)
			}
		}
	}
}

func (r *rules) checkAggregates(services []*Service, states *compiled) {
	for _, s := range services {
		aggregates := map[string]string{}
		for _, name := range slices.Sorted(maps.Keys(s.Aggregates)) {
			a := s.Aggregates[name]
			if !slices.Contains(s.Contracts.Publishes, a.Events) {
				r.add("%s: publishes does not list %s, the events of the aggregate %s", s.manifest(), a.Events, name)
			}
			if other, ok := aggregates[a.Events]; ok {
				r.add("%s: the aggregates %s and %s have the same events", s.manifest(), other, name)
			}
			aggregates[a.Events] = name
			if n := file(states, s.StatePath(a)).Messages().Len(); n != 1 {
				r.add("services/%s: the state of the aggregate %s has %d messages and not one", s.StatePath(a), name, n)
			}
		}
	}
}
