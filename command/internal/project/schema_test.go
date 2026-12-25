package project

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// The wanted versions come from sha384sum, as docs/19-schema-registry.md
// describes.
func TestSchemas(t *testing.T) {
	root := t.TempDir()
	files := []string{"first/v1/events.proto", "second/v1/events.proto"}
	for name, content := range map[string]string{
		files[0]: "syntax = \"proto3\";\npackage first.v1;\nimport \"google/protobuf/any.proto\";\nimport \"second/v1/events.proto\";\n",
		files[1]: "syntax = \"proto3\";\npackage second.v1;\n",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	compiled, err := compile([]string{root}, files)
	if err != nil {
		t.Fatal(err)
	}
	names, err := schemas(root, files, compiled.set)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		files[0]: "kontor:first.v1.events/3610d494ad46e213681620b2ec7e691c",
		files[1]: "kontor:second.v1.events/8e5f6e5e730bdad84f48d9137622c38d",
	}
	for _, file := range files {
		if names[file] != want[file] {
			t.Errorf("the version of %s is %s, want %s", file, names[file], want[file])
		}
	}
	if len(names) != len(files) {
		t.Errorf("the versions are %v", names)
	}
}

func TestSchemasOfTheReference(t *testing.T) {
	before, err := Load(reference)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(reference)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "proto/transfer/v1/transfer.proto")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(content, "// A comment.\n"...), 0o644); err != nil {
		t.Fatal(err)
	}
	after, err := Load(root)
	if err != nil {
		t.Fatal(err)
	}
	for file, changed := range map[string]bool{
		"transfer/v1/transfer.proto": true,
		"gateway/v1/events.proto":    true,
		"booking/v1/events.proto":    false,
	} {
		if (before.Schemas[file] != after.Schemas[file]) != changed {
			t.Errorf("the version of %s was %s and is %s", file, before.Schemas[file], after.Schemas[file])
		}
	}
}

// The command compiles contracts against the messages that it contains, so the
// sources that give the version have to be the ones of these messages.
func TestSources(t *testing.T) {
	files := []string{"buf/validate/validate.proto", "kontor/v1/options.proto"}
	compiled, err := compile([]string{"imports"}, files)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		contained, err := protoregistry.GlobalFiles.FindFileByPath(name)
		if err != nil {
			t.Fatal(err)
		}
		source := protodesc.ToFileDescriptorProto(file(compiled, name))
		source.SourceCodeInfo = nil
		if !proto.Equal(source, protodesc.ToFileDescriptorProto(contained)) {
			t.Errorf("imports/%s differs from the messages that the command contains", name)
		}
	}
	options := "kontor/v1/options.proto"
	declared, err := os.ReadFile(filepath.Join("../../../proto", options))
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(filepath.Join("imports", options))
	if err != nil || !bytes.Equal(source, declared) {
		t.Errorf("imports/%s differs from proto/%[1]s: %v", options, err)
	}
}
