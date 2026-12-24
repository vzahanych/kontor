// Package classified finds the fields of a message that carry a data class.
package classified

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime/contract"
)

// Value is the content of a classified field, or one element of it when the
// field is a list. Path leads from the message to the value by the numbers of
// the fields, the indexes of the lists and the quoted keys of the maps.
type Value struct {
	Field protoreflect.FieldDescriptor
	Class string
	Path  string
	Text  string
}

// Class returns the data class of a field as a manifest names it. It is
// empty for a field without one.
func Class(field protoreflect.FieldDescriptor) string {
	if !proto.HasExtension(field.Options(), contract.E_DataClass) {
		return ""
	}
	class := proto.GetExtension(field.Options(), contract.E_DataClass).(contract.DataClass)
	return strings.ToLower(strings.TrimPrefix(class.String(), "DATA_CLASS_"))
}

// Change replaces each classified value of m with the result of change. It
// leaves out a field that records its own presence and is not set.
func Change(m protoreflect.Message, change func(Value) (string, error)) error {
	return walk(m, "", change)
}

func walk(m protoreflect.Message, path string, change func(Value) (string, error)) error {
	if !m.IsValid() {
		return nil
	}
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		at := path + strconv.Itoa(int(field.Number()))
		if class := Class(field); class != "" {
			if err := replace(m, field, class, at, change); err != nil {
				return err
			}
			continue
		}
		if !m.Has(field) {
			continue
		}
		var err error
		switch {
		case field.IsMap():
			if field.MapValue().Message() == nil {
				continue
			}
			m.Get(field).Map().Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
				err = walk(value.Message(), at+"."+strconv.Quote(key.String())+".", change)
				return err == nil
			})
		case field.Message() == nil:
		case field.IsList():
			list := m.Get(field).List()
			for j := 0; j < list.Len() && err == nil; j++ {
				err = walk(list.Get(j).Message(), at+"."+strconv.Itoa(j)+".", change)
			}
		default:
			err = walk(m.Get(field).Message(), at+".", change)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// replace changes the values of one classified field.
func replace(m protoreflect.Message, field protoreflect.FieldDescriptor, class, path string, change func(Value) (string, error)) error {
	one := func(value protoreflect.Value, path string) (protoreflect.Value, error) {
		binary := field.Kind() == protoreflect.BytesKind
		text := value.String()
		if binary {
			text = string(value.Bytes())
		}
		text, err := change(Value{Field: field, Class: class, Path: path, Text: text})
		if err != nil {
			return value, fmt.Errorf("the field %s: %w", field.FullName(), err)
		}
		if binary {
			return protoreflect.ValueOfBytes([]byte(text)), nil
		}
		return protoreflect.ValueOfString(text), nil
	}
	if field.IsList() {
		if !m.Has(field) {
			return nil
		}
		list := m.Mutable(field).List()
		for i := range list.Len() {
			value, err := one(list.Get(i), path+"."+strconv.Itoa(i))
			if err != nil {
				return err
			}
			list.Set(i, value)
		}
		return nil
	}
	if field.HasPresence() && !m.Has(field) {
		return nil
	}
	value, err := one(m.Get(field), path)
	if err != nil {
		return err
	}
	m.Set(field, value)
	return nil
}

// Contains reports whether a message of the type has, at any depth, a
// classified field whose class is not among classes.
func Contains(message protoreflect.MessageDescriptor, classes []string) bool {
	seen := map[protoreflect.FullName]bool{}
	var contains func(protoreflect.MessageDescriptor) bool
	contains = func(message protoreflect.MessageDescriptor) bool {
		if seen[message.FullName()] {
			return false
		}
		seen[message.FullName()] = true
		for i := range message.Fields().Len() {
			field := message.Fields().Get(i)
			if class := Class(field); class != "" && !slices.Contains(classes, class) {
				return true
			}
			if nested := field.Message(); nested != nil && contains(nested) {
				return true
			}
		}
		return false
	}
	return contains(message)
}

// Redact returns a copy of m that has the name of the data class in brackets
// in place of each classified text. Classified bytes are left out, because
// JSON would show the brackets in Base64.
func Redact(m proto.Message) proto.Message {
	redacted := proto.Clone(m)
	// The function returns no error, so Change returns none.
	_ = Change(redacted.ProtoReflect(), func(v Value) (string, error) {
		if v.Field.Kind() == protoreflect.BytesKind {
			return "", nil
		}
		return "[" + v.Class + "]", nil
	})
	return redacted
}
