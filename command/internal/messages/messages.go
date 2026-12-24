// Package messages writes the Go types of Protocol Buffers messages.
package messages

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"google.golang.org/protobuf/cmd/protoc-gen-go/internal_gengo"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	"kontor/command/internal/project"
)

// published are the Go packages of the imported files that are not generated.
// A second Go package with the same messages would end the program at its
// start.
var published = []string{
	"Mbuf/validate/validate.proto=buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate",
	"Mkontor/v1/options.proto=kontor/runtime/contract",
}

// New returns the generator of the given files of set, which knows the Go
// names of all messages in set.
func New(p *project.Project, set *descriptorpb.FileDescriptorSet, files []string) (*protogen.Plugin, error) {
	parameters := append([]string{"module=" + p.Module}, published...)
	for _, file := range p.ContractFiles {
		folder := path.Dir(file)
		parameters = append(parameters, fmt.Sprintf("M%s=%s;%s", file, path.Join(p.Module, "gen", folder), packageName(folder)))
	}
	for _, s := range p.Services {
		for _, a := range s.Aggregates {
			parameters = append(parameters, fmt.Sprintf("M%s=%s;gen", s.StatePath(a), path.Join(p.Module, "services", s.Name, "internal/gen")))
		}
	}
	parameter := strings.Join(parameters, ",")
	return protogen.Options{}.New(&pluginpb.CodeGeneratorRequest{
		FileToGenerate: files,
		Parameter:      &parameter,
		ProtoFile:      set.File,
	})
}

// Write returns the files of plugin by their names relative to the project.
func Write(plugin *protogen.Plugin) (map[string][]byte, error) {
	for _, file := range plugin.Files {
		if file.Generate {
			internal_gengo.GenerateFile(plugin, file)
		}
	}
	response := plugin.Response()
	if response.Error != nil {
		return nil, errors.New(response.GetError())
	}
	files := map[string][]byte{}
	for _, file := range response.File {
		files[file.GetName()] = []byte(file.GetContent())
	}
	return files, nil
}

// packageName joins the last two elements of a folder, so incomingpayments/v1
// gives incomingpaymentsv1.
func packageName(folder string) string {
	elements := strings.Split(folder, "/")
	return strings.Join(elements[max(0, len(elements)-2):], "")
}
