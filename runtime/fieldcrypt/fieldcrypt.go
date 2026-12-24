// Package fieldcrypt encrypts the classified values of a service before they
// leave it, and decrypts them for its business functions. The keys come from
// Vault.
package fieldcrypt

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime/contract"
	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/classified"
	"kontor/runtime/internal/environment"
)

const scope = "kontor/runtime/fieldcrypt"

// The name of a tenant becomes a part of a path of Vault, and the tenant of a
// consumed event is a text that another service wrote.
var tenantName = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// Config names the service and the data classes of its manifest. A service
// without a data class leaves every classified field encrypted. An empty
// file name stands for the place of the settings file in a pod.
type Config struct {
	Service         string
	Classes         []string
	EnvironmentFile string
}

// Keys encrypts and decrypts classified values with keys from Vault.
type Keys struct {
	service string
	classes []string
	write   func(ctx context.Context, path string, request, data any) error

	// current holds the data keys that encrypt, and opened the ones that
	// decrypt.
	current *cache[yearKey]
	opened  *cache[wrappedKey]

	// readable holds for each message type whether the service can read all
	// of its fields.
	readable sync.Map

	tracer   trace.Tracer
	duration metric.Float64Histogram
	values   metric.Int64Counter
	rejected metric.Int64Counter
}

// Open returns when Vault has created a data key for every tenant and every
// class of cfg. It repeats a failed attempt until ctx ends.
func Open(ctx context.Context, id *identity.Identity, cfg Config) (*Keys, error) {
	if cfg.Service == "" {
		return nil, errors.New("fieldcrypt: the configuration names no service")
	}
	tenants, err := environment.Tenants(cfg.EnvironmentFile)
	if err != nil {
		return nil, fmt.Errorf("fieldcrypt: %w", err)
	}
	for _, tenant := range tenants {
		if !tenantName.MatchString(tenant) {
			return nil, refusedTenant(tenant)
		}
	}
	k, err := newKeys(cfg, id.Vault().Write)
	if err != nil {
		return nil, err
	}
	err = attempt.Await(ctx, "field encryption", func(ctx context.Context) error {
		for _, tenant := range tenants {
			for _, class := range k.classes {
				if _, err := k.create(ctx, yearKey{k.service, class, tenant, time.Now().UTC().Year()}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return k, nil
}

func newKeys(cfg Config, write func(ctx context.Context, path string, request, data any) error) (*Keys, error) {
	k := &Keys{
		service: cfg.Service,
		classes: slices.Clone(cfg.Classes),
		write:   write,
		current: newCache[yearKey](),
		opened:  newCache[wrappedKey](),
		tracer:  otel.Tracer(scope),
	}
	if err := k.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	return k, nil
}

func refusedTenant(tenant string) error {
	return fmt.Errorf("fieldcrypt: %q is not the name of a tenant", tenant)
}

// Encrypt returns a copy of event with its classified fields encrypted under
// the keys of the year.
func (k *Keys) Encrypt(ctx context.Context, tenant string, year int, event proto.Message) (proto.Message, error) {
	encrypted := proto.Clone(event)
	place, err := placeOf(encrypted.ProtoReflect())
	if err != nil {
		return nil, err
	}
	err = classified.Change(encrypted.ProtoReflect(), func(v classified.Value) (string, error) {
		return k.encrypt(ctx, yearKey{k.service, v.Class, tenant, year}, place+v.Path, v.Text)
	})
	if err != nil {
		return nil, fmt.Errorf("fieldcrypt: %w", err)
	}
	return encrypted, nil
}

// Decrypt decrypts the classified fields of event, which publisher has
// encrypted. It leaves the fields of a class that the service does not list
// as they are.
func (k *Keys) Decrypt(ctx context.Context, publisher, tenant string, event proto.Message) error {
	place, err := placeOf(event.ProtoReflect())
	if err != nil {
		return err
	}
	err = classified.Change(event.ProtoReflect(), func(v classified.Value) (string, error) {
		// An event that was recorded before the field was added to the
		// contract has no content for it.
		if v.Text == "" || !slices.Contains(k.classes, v.Class) {
			return v.Text, nil
		}
		return k.decrypt(ctx, publisher, v.Class, tenant, place+v.Path, v.Text)
	})
	if err != nil {
		return fmt.Errorf("fieldcrypt: %w", err)
	}
	return nil
}

// ShouldValidate returns false for a field that Decrypt leaves encrypted and
// for a message that contains one. It is the method of the interface Filter
// of protovalidate.
func (k *Keys) ShouldValidate(_ protoreflect.Message, descriptor protoreflect.Descriptor) bool {
	switch d := descriptor.(type) {
	case protoreflect.FieldDescriptor:
		class := classified.Class(d)
		return class == "" || slices.Contains(k.classes, class)
	case protoreflect.MessageDescriptor:
		if readable, ok := k.readable.Load(d.FullName()); ok {
			return readable.(bool)
		}
		readable := !classified.Contains(d, k.classes)
		k.readable.Store(d.FullName(), readable)
		return readable
	}
	return true
}

// Tx returns a transaction that encrypts and decrypts classified columns
// under the keys of the year. With the year 0 it refuses to encrypt.
func (k *Keys) Tx(tx db.Tx, year int) db.Tx {
	return transaction{tx, k, year}
}

// placeOf returns the beginning of the place of each value of an event,
// which is its type and its key.
func placeOf(event protoreflect.Message) (string, error) {
	descriptor := event.Descriptor()
	name := proto.GetExtension(descriptor.Options(), contract.E_Key).(string)
	field := descriptor.Fields().ByName(protoreflect.Name(name))
	if field == nil {
		return "", fmt.Errorf("fieldcrypt: the message %s has no key", descriptor.FullName())
	}
	return string(descriptor.FullName()) + "/" + event.Get(field).String() + "/", nil
}

func (k *Keys) encrypt(ctx context.Context, key yearKey, place, text string) (string, error) {
	if !slices.Contains(k.classes, key.class) {
		return "", fmt.Errorf("the service does not list the data class %s", key.class)
	}
	if !tenantName.MatchString(key.tenant) {
		return "", refusedTenant(key.tenant)
	}
	data, err := k.create(ctx, key)
	if err != nil {
		return "", err
	}
	k.count(ctx, "encrypt", key.class)
	return seal(data, key, place, text), nil
}

func (k *Keys) decrypt(ctx context.Context, service, class, tenant, place, value string) (string, error) {
	if !tenantName.MatchString(tenant) {
		return "", refusedTenant(tenant)
	}
	v, err := parse(value)
	if err == nil && v.service != service {
		err = fmt.Errorf("the value names the service %s and not %s", strconv.Quote(v.service), service)
	}
	if err != nil {
		k.reject(ctx, class)
		return "", err
	}
	key := yearKey{service, class, tenant, v.year}
	data, err := k.open(ctx, wrappedKey{key, v.wrapped})
	if err != nil {
		return "", err
	}
	text, err := v.open(data, key, place)
	if err != nil {
		k.reject(ctx, class)
		return "", err
	}
	k.count(ctx, "decrypt", class)
	return text, nil
}
