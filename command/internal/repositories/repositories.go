// Package repositories writes the query functions of the services with sqlc
// and the types of their classified columns.
package repositories

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"

	"github.com/sqlc-dev/sqlc/pkg/cli"

	"kontor/command/internal/project"
)

// tool is the first argument of the process that runs sqlc.
const tool = "run-sqlc"

// RunTool runs sqlc and ends the process if Generate has started it for that.
// sqlc ends its process when a query is wrong, so Generate starts the running
// program a second time. A program that calls Generate calls RunTool first.
func RunTool() {
	if len(os.Args) == 3 && os.Args[1] == tool {
		os.Exit(cli.Run([]string{"generate", "--no-remote", "--file", os.Args[2]}))
	}
}

// Generate returns the files by their names relative to the project.
func Generate(p *project.Project) (map[string][]byte, error) {
	folder, err := os.MkdirTemp("", "kontor-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(folder)

	var services []*project.Service
	for _, s := range p.Services {
		if s.Database.Name == "" {
			continue
		}
		_, err := os.Stat(filepath.Join(p.Root, queries(s)))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		// sqlc names a file in its errors by the path relative to its
		// configuration, which is the path in the project for a copy.
		for _, name := range []string{migrations(s), queries(s)} {
			if err := os.CopyFS(filepath.Join(folder, name), os.DirFS(filepath.Join(p.Root, name))); err != nil {
				return nil, err
			}
		}
		services = append(services, s)
	}
	if len(services) == 0 {
		return nil, nil
	}
	if err := runTool(folder, services); err != nil {
		return nil, err
	}

	files := map[string][]byte{}
	for _, s := range services {
		output, err := readOutput(folder, s)
		if err != nil {
			return nil, err
		}
		maps.Copy(files, output)
	}
	return files, nil
}

func migrations(s *project.Service) string {
	return path.Join("services", s.Name, "db/migrations")
}

func queries(s *project.Service) string {
	return path.Join("services", s.Name, "db/queries")
}

func generated(s *project.Service) string {
	return path.Join("services", s.Name, "internal/gen")
}

func runTool(folder string, services []*project.Service) error {
	content, err := json.Marshal(configure(services))
	if err != nil {
		return err
	}
	name := filepath.Join(folder, "sqlc.json")
	if err := os.WriteFile(name, content, 0o600); err != nil {
		return err
	}
	program, err := os.Executable()
	if err != nil {
		return err
	}
	var output bytes.Buffer
	command := exec.Command(program, tool, name)
	// sqlc reads settings from the environment that change its output.
	command.Env = []string{}
	command.Stderr = &output
	err = command.Run()
	if _, ok := errors.AsType[*exec.ExitError](err); !ok {
		return err
	}
	var faults []error
	for line := range strings.Lines(output.String()) {
		if !strings.HasPrefix(line, "# package") {
			faults = append(faults, errors.New(strings.TrimSpace(line)))
		}
	}
	if len(faults) == 0 {
		return fmt.Errorf("sqlc: %w", err)
	}
	return errors.Join(faults...)
}

func readOutput(folder string, s *project.Service) (map[string][]byte, error) {
	files := map[string][]byte{}
	entries, err := os.ReadDir(filepath.Join(folder, generated(s)))
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		// The transaction of a business function has neither CopyFrom nor
		// SendBatch, and fieldcrypt could not encrypt their arguments.
		if name := entry.Name(); name == "copyfrom.go" || name == "batch.go" {
			return nil, fmt.Errorf("%s: a query has one of the commands :copyfrom, :batchexec, :batchmany and :batchone, which the transaction of a business function does not offer", queries(s))
		}
		content, err := os.ReadFile(filepath.Join(folder, generated(s), entry.Name()))
		if err != nil {
			return nil, err
		}
		files[path.Join(generated(s), entry.Name())] = content
	}

	columns := classifiedColumns(s)
	if len(columns) == 0 {
		return files, nil
	}
	if err := checkNames(s, columns); err != nil {
		return nil, err
	}
	content, err := writeColumns(columns)
	if err != nil {
		return nil, err
	}
	files[path.Join(generated(s), "classified.go")] = content
	return files, nil
}

// configure returns the configuration of sqlc.
func configure(services []*project.Service) any {
	type object = map[string]any
	moment := object{"import": "time", "type": "Time"}
	absent := object{"import": "time", "type": "Time", "pointer": true}

	var packages []object
	for _, s := range services {
		var overrides []object
		// sqlc knows a type by the second name when a query contains a cast.
		for _, name := range []string{"date", "timestamptz", "pg_catalog.timestamptz"} {
			overrides = append(overrides,
				object{"db_type": name, "go_type": moment},
				object{"db_type": name, "nullable": true, "go_type": absent})
		}
		for _, c := range classifiedColumns(s) {
			overrides = append(overrides, object{"column": c.Table + "." + c.Name, "go_type": object{"type": c.Type}})
		}
		packages = append(packages, object{
			"engine":  "postgresql",
			"schema":  migrations(s),
			"queries": queries(s),
			"gen": object{"go": object{
				"package":                      "gen",
				"out":                          generated(s),
				"sql_package":                  "pgx/v5",
				"emit_pointers_for_null_types": true,
				"omit_unused_structs":          true,
				"overrides":                    overrides,
			}},
		})
	}
	return object{"version": "2", "sql": packages}
}
