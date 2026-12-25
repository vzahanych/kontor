// Package project reads the declarations of a Kontor project and checks the
// rules that the generators rely on.
package project

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/mod/modfile"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Project is a project whose declarations follow the rules.
type Project struct {
	// Root is the folder of the project.
	Root string
	// Module is the path of the Go module of the project.
	Module string
	// Contracts holds the files of proto and every file that they import, each
	// one after its imports.
	Contracts *descriptorpb.FileDescriptorSet
	// States holds the files of the states in the same form.
	States *descriptorpb.FileDescriptorSet
	// ContractFiles are the names of the files of proto, relative to it.
	ContractFiles []string
	// Schemas holds the name of the version of each file of Contracts.
	Schemas map[string]string
	// Services are in the order of their names.
	Services []*Service
}

// Load reads the project in the folder root. Its error names every rule that
// a declaration breaks.
func Load(root string) (*Project, error) {
	module, err := modulePath(root)
	if err != nil {
		return nil, err
	}
	services, err := readServices(root)
	if err != nil {
		return nil, err
	}

	protoRoot := filepath.Join(root, "proto")
	files, err := protoFiles(protoRoot)
	if err != nil {
		return nil, err
	}
	contracts, err := compile([]string{protoRoot}, files)
	if err != nil {
		return nil, err
	}
	// The states have a compilation of their own, so a contract that imports
	// one does not compile.
	var stateFiles []string
	for _, s := range services {
		for _, a := range s.Aggregates {
			stateFiles = append(stateFiles, s.StatePath(a))
		}
	}
	states, err := compile([]string{protoRoot, filepath.Join(root, "services")}, stateFiles)
	if err != nil {
		return nil, err
	}

	if err := check(services, files, contracts, states); err != nil {
		return nil, err
	}
	versions, err := schemas(protoRoot, files, contracts.set)
	if err != nil {
		return nil, err
	}
	return &Project{Root: root, Module: module, Contracts: contracts.set, States: states.set, ContractFiles: files, Schemas: versions, Services: services}, nil
}

func modulePath(root string) (string, error) {
	name := filepath.Join(root, "go.mod")
	content, err := os.ReadFile(name)
	if err != nil {
		return "", err
	}
	module := modfile.ModulePath(content)
	if module == "" {
		return "", fmt.Errorf("%s names no module", name)
	}
	return module, nil
}

func protoFiles(root string) ([]string, error) {
	var files []string
	err := fs.WalkDir(os.DirFS(root), ".", func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasSuffix(path, ".proto") {
			files = append(files, path)
		}
		return err
	})
	if err == nil && len(files) == 0 {
		err = errors.New("the folder proto contains no contract")
	}
	return files, err
}
