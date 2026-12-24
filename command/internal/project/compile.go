package project

import (
	"context"
	"errors"

	"github.com/bufbuild/protocompile"
	"github.com/bufbuild/protocompile/reporter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	// Contracts import the options of both packages, and the command compiles
	// them against the descriptors that it contains.
	_ "buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	_ "kontor/runtime/contract"
)

// compiled holds Protocol Buffers files in two forms: as messages, each one
// after its imports, and linked.
type compiled struct {
	set   *descriptorpb.FileDescriptorSet
	files *protoregistry.Files
}

// compile compiles files, whose names are relative to one of the roots. Its
// error names every fault that the compiler finds.
func compile(roots, files []string) (*compiled, error) {
	var faults []error
	compiler := protocompile.Compiler{
		Resolver: protocompile.CompositeResolver{
			protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: roots}),
			protocompile.ResolverFunc(contained),
		},
		SourceInfoMode: protocompile.SourceInfoStandard,
		Reporter: reporter.NewReporter(func(err reporter.ErrorWithPos) error {
			faults = append(faults, err)
			return nil
		}, nil),
	}
	results, err := compiler.Compile(context.Background(), files...)
	if len(faults) > 0 {
		return nil, errors.Join(faults...)
	}
	if err != nil {
		return nil, err
	}

	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(file protoreflect.FileDescriptor) {
		if seen[file.Path()] {
			return
		}
		seen[file.Path()] = true
		for i := range file.Imports().Len() {
			add(file.Imports().Get(i).FileDescriptor)
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(file))
	}
	for _, file := range results {
		add(file)
	}

	// The compiler gives the options types of its own. Decoding them again
	// gives them the Go types that proto.GetExtension expects.
	content, err := proto.Marshal(set)
	if err != nil {
		return nil, err
	}
	typed := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(content, typed); err != nil {
		return nil, err
	}
	linked, err := protodesc.NewFiles(typed)
	if err != nil {
		return nil, err
	}
	return &compiled{set: typed, files: linked}, nil
}

func contained(path string) (protocompile.SearchResult, error) {
	file, err := protoregistry.GlobalFiles.FindFileByPath(path)
	if err != nil {
		return protocompile.SearchResult{}, err
	}
	return protocompile.SearchResult{Desc: file}, nil
}
