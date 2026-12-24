package repositories

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"go/format"
	"maps"
	"slices"
	"strings"
	"text/template"

	"kontor/command/internal/names"
	"kontor/command/internal/project"
)

//go:embed classified.go.tmpl
var classifiedFile string

var classifiedTemplate = template.Must(template.New("classified.go").Parse(classifiedFile))

// column is a classified column with its Go type.
type column struct {
	Table, Name, Class, Type string
}

func classifiedColumns(s *project.Service) []column {
	var columns []column
	for _, name := range slices.Sorted(maps.Keys(s.Database.ClassifiedColumns)) {
		table, field, _ := strings.Cut(name, ".")
		columns = append(columns, column{table, field, s.Database.ClassifiedColumns[name], names.Go(table + "_" + field)})
	}
	return columns
}

func writeColumns(columns []column) ([]byte, error) {
	var content bytes.Buffer
	if err := classifiedTemplate.Execute(&content, columns); err != nil {
		return nil, err
	}
	return format.Source(content.Bytes())
}

// checkNames reports two columns whose types have one name.
func checkNames(s *project.Service, columns []column) error {
	declared := map[string]string{}
	var broken []error
	for _, c := range columns {
		place := c.Table + "." + c.Name
		if other, ok := declared[c.Type]; ok {
			broken = append(broken, fmt.Errorf("services/%s/service.yaml: the generated name %s stands for the classified columns %s and %s", s.Name, c.Type, other, place))
		}
		declared[c.Type] = place
	}
	return errors.Join(broken...)
}
