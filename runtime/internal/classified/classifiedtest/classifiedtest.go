// Package classifiedtest holds message types with every kind of classified
// field for the tests of the packages that handle them.
package classifiedtest

import (
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	_ "kontor/runtime/contract"
)

const file = `
name: "classifiedtest.proto"
package: "test.v1"
syntax: "proto3"
dependency: "kontor/v1/options.proto"
message_type {
  name: "Received"
  options { [kontor.v1.key]: "id" }
  field { name: "id" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL }
  field { name: "payment" number: 2 type: TYPE_MESSAGE type_name: ".test.v1.Payment" label: LABEL_OPTIONAL }
}
message_type {
  name: "Payment"
  field { name: "amount" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL options { [kontor.v1.data_class]: DATA_CLASS_FINANCIAL } }
  field { name: "currency" number: 2 type: TYPE_STRING label: LABEL_OPTIONAL }
  field { name: "debtor" number: 3 type: TYPE_MESSAGE type_name: ".test.v1.Party" label: LABEL_OPTIONAL }
  field { name: "parties" number: 4 type: TYPE_MESSAGE type_name: ".test.v1.Party" label: LABEL_REPEATED }
  field { name: "roles" number: 5 type: TYPE_MESSAGE type_name: ".test.v1.Payment.RolesEntry" label: LABEL_REPEATED }
  field { name: "lines" number: 6 type: TYPE_STRING label: LABEL_REPEATED options { [kontor.v1.data_class]: DATA_CLASS_PERSONAL } }
  field { name: "document" number: 7 type: TYPE_BYTES label: LABEL_OPTIONAL options { [kontor.v1.data_class]: DATA_CLASS_PERSONAL } }
  field { name: "note" number: 8 type: TYPE_STRING label: LABEL_OPTIONAL proto3_optional: true oneof_index: 0 options { [kontor.v1.data_class]: DATA_CLASS_PERSONAL } }
  oneof_decl { name: "_note" }
  nested_type {
    name: "RolesEntry"
    field { name: "key" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL }
    field { name: "value" number: 2 type: TYPE_MESSAGE type_name: ".test.v1.Party" label: LABEL_OPTIONAL }
    options { map_entry: true }
  }
}
message_type {
  name: "Party"
  field { name: "name" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL options { [kontor.v1.data_class]: DATA_CLASS_PERSONAL } }
  field { name: "agent" number: 2 type: TYPE_MESSAGE type_name: ".test.v1.Party" label: LABEL_OPTIONAL }
}
message_type {
  name: "Cleared"
  options { [kontor.v1.key]: "id" }
  field { name: "id" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL }
}
`

var messages = func() protoreflect.MessageDescriptors {
	var parsed descriptorpb.FileDescriptorProto
	if err := prototext.Unmarshal([]byte(file), &parsed); err != nil {
		panic(err)
	}
	descriptor, err := protodesc.NewFile(&parsed, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	return descriptor.Messages()
}()

// Message returns the message with the name whose content is given in the
// text format of Protocol Buffers.
func Message(name protoreflect.Name, content string) *dynamicpb.Message {
	m := dynamicpb.NewMessage(messages.ByName(name))
	if err := prototext.Unmarshal([]byte(content), m); err != nil {
		panic(err)
	}
	return m
}

// Payment is the content of a Received with a value in each classified
// field.
const Payment = `
id: "payment-1"
payment {
  amount: "125000"
  currency: "EUR"
  debtor { name: "Erika" agent { name: "Bank" } }
  parties { name: "one" }
  parties { name: "two" }
  roles { key: "a.1" value { name: "three" } }
  lines: "first"
  lines: "second"
  document: "\xff\x00"
  note: ""
}
`
