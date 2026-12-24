// Package runtimetables writes the migrations of the schema kontor and the
// policies of the tables of a service.
package runtimetables

import (
	"bytes"
	"embed"
	"io/fs"
	"maps"
	"path"
	"slices"
	"text/template"

	"kontor/command/internal/project"
)

// A versioned file never changes after its release, because Flyway stops when
// the checksum of an applied file differs.
//
//go:embed kontor service
var migrations embed.FS

type values struct {
	Role              string
	Aggregates        []string
	ClassifiedColumns []string
}

// Generate returns the files by their names relative to the project.
func Generate(p *project.Project) (map[string][]byte, error) {
	templates := map[string]*template.Template{}
	err := fs.WalkDir(migrations, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		content, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		templates[name], err = template.New(name).Parse(string(content))
		return err
	})
	if err != nil {
		return nil, err
	}

	files := map[string][]byte{}
	for _, s := range p.Services {
		if s.Database.Name == "" {
			continue
		}
		v := values{
			Role:              s.Database.Name + "_app",
			Aggregates:        slices.Sorted(maps.Keys(s.Aggregates)),
			ClassifiedColumns: slices.Sorted(maps.Keys(s.Database.ClassifiedColumns)),
		}
		for name, t := range templates {
			var content bytes.Buffer
			if err := t.Execute(&content, v); err != nil {
				return nil, err
			}
			files[path.Join("services", s.Name, "internal/gen/migrations", name)] = content.Bytes()
		}
	}
	return files, nil
}
