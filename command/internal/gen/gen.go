// Package gen runs the generators and writes their files.
package gen

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"kontor/command/internal/aggregates"
	"kontor/command/internal/contracts"
	"kontor/command/internal/names"
	"kontor/command/internal/project"
	"kontor/command/internal/repositories"
	"kontor/command/internal/runtimetables"
	"kontor/command/internal/service"
	"kontor/command/internal/skeleton"
)

// Files returns the files of all generators for the project in the folder
// root, by their names relative to it. A business file is among them only when
// it does not exist. Each line of unused names a business function that no
// declaration demands.
func Files(root string) (files map[string][]byte, unused []string, err error) {
	p, err := project.Load(root)
	if err != nil {
		return nil, nil, err
	}
	files = map[string][]byte{}
	for _, generate := range []func(*project.Project) (map[string][]byte, error){
		contracts.Generate,
		runtimetables.Generate,
		repositories.Generate,
		aggregates.Generate,
		service.Generate,
	} {
		output, err := generate(p)
		if err != nil {
			return nil, nil, err
		}
		for name, content := range output {
			if _, ok := files[name]; ok {
				return nil, nil, fmt.Errorf("two declarations give the generated file %s", name)
			}
			files[name] = content
		}
	}
	if err := names.Check(files); err != nil {
		return nil, nil, err
	}
	business, unused, err := skeleton.Generate(p)
	if err != nil {
		return nil, nil, err
	}
	maps.Copy(files, business)
	return files, unused, nil
}

// Write brings the generated folders of the project to the state of files and
// returns the names of the files that it wrote and removed.
func Write(root string, files map[string][]byte) (written, removed []string, err error) {
	for _, name := range slices.Sorted(maps.Keys(files)) {
		path := filepath.Join(root, name)
		current, err := os.ReadFile(path)
		if err == nil && bytes.Equal(current, files[name]) {
			continue
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return written, removed, err
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return written, removed, err
		}
		if err := os.WriteFile(path, files[name], 0o644); err != nil {
			return written, removed, err
		}
		written = append(written, name)
	}
	stale, err := staleFiles(root, files)
	if err != nil {
		return written, removed, err
	}
	for _, name := range stale {
		if err := os.Remove(filepath.Join(root, name)); err != nil {
			return written, removed, err
		}
		removed = append(removed, name)
	}
	return written, removed, nil
}

// staleFiles returns the files that no generator returned and that lie in a
// folder which belongs to the command.
func staleFiles(root string, files map[string][]byte) ([]string, error) {
	folders := []string{"gen"}
	for _, pattern := range []string{"services/*/internal/gen", "services/*/cmd"} {
		found, err := fs.Glob(os.DirFS(root), pattern)
		if err != nil {
			return nil, err
		}
		folders = append(folders, found...)
	}
	var stale []string
	for _, folder := range folders {
		err := filepath.WalkDir(filepath.Join(root, folder), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			name, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if _, ok := files[filepath.ToSlash(name)]; !ok {
				stale = append(stale, name)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return stale, nil
}
