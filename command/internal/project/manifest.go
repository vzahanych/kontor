package project

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

//go:embed service.schema.json
var manifestSchema []byte

// Service is the part of a manifest that the rules and the generators read.
type Service struct {
	Name      string `yaml:"service"`
	Contracts struct {
		RPC       []string `yaml:"rpc"`
		Publishes []string `yaml:"publishes"`
		Consumes  []string `yaml:"consumes"`
		Calls     []string `yaml:"calls"`
	} `yaml:"contracts"`
	Aggregates map[string]Aggregate `yaml:"aggregates"`
	Database   struct {
		Name              string            `yaml:"name"`
		Pool              int               `yaml:"pool"`
		ClassifiedColumns map[string]string `yaml:"classified_columns"`
	} `yaml:"database"`
	Jobs        []Job          `yaml:"jobs"`
	DataClasses []string       `yaml:"data_classes"`
	Resources   map[string]any `yaml:"resources"`
	// HasQueries is set when the folder db/queries contains a query.
	HasQueries bool `yaml:"-"`
}

type Job struct {
	Name  string        `yaml:"name"`
	Every time.Duration `yaml:"every"`
}

type Aggregate struct {
	Events string `yaml:"events"`
	State  string `yaml:"state"`
}

// StatePath returns the name of the state file of a relative to the folder
// services.
func (s *Service) StatePath(a Aggregate) string {
	return path.Join(s.Name, a.State)
}

func (s *Service) manifest() string {
	return path.Join("services", s.Name, "service.yaml")
}

// readServices reads the manifests in the order of their folders. Its error
// also names each file that a manifest names and that does not exist.
func readServices(root string) ([]*Service, error) {
	schema, err := compileSchema()
	if err != nil {
		return nil, err
	}
	folders, err := os.ReadDir(filepath.Join(root, "services"))
	if err != nil {
		return nil, err
	}
	var services []*Service
	var broken []error
	for _, folder := range folders {
		if !folder.IsDir() {
			continue
		}
		s, err := readService(root, folder.Name(), schema)
		if err != nil {
			broken = append(broken, err)
			continue
		}
		services = append(services, s)
	}
	return services, errors.Join(broken...)
}

func readService(root, folder string, schema *jsonschema.Schema) (*Service, error) {
	name := path.Join("services", folder, "service.yaml")
	content, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		return nil, err
	}
	var document any
	if err := yaml.Unmarshal(content, &document); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if err := schema.Validate(document); err != nil {
		return nil, schemaError(name, err)
	}
	s := &Service{}
	if err := yaml.Unmarshal(content, s); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if s.Name != folder {
		return nil, fmt.Errorf("%s: the service %s lies in the folder %s", name, s.Name, folder)
	}

	named := slices.Concat(s.Contracts.RPC, s.Contracts.Publishes)
	for _, a := range s.Aggregates {
		named = append(named, a.Events, path.Join("services", s.StatePath(a)))
	}
	var missing []error
	for _, file := range named {
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			missing = append(missing, fmt.Errorf("%s: %w", name, err))
		}
	}
	queries := path.Join("services", s.Name, "db/queries")
	files, err := fs.Glob(os.DirFS(root), queries+"/*.sql")
	if err != nil {
		return nil, err
	}
	s.HasQueries = len(files) > 0
	// The generated code passes the query functions to the function that
	// writes the read tables of an aggregate and to the one of a method.
	if serves := s.Resources != nil && len(s.Contracts.RPC) > 0; !s.HasQueries && (serves || len(s.Aggregates) > 0) {
		missing = append(missing, fmt.Errorf("%s: the service has an aggregate or an RPC method and no query in %s", name, queries))
	}
	return s, errors.Join(missing...)
}

func compileSchema() (*jsonschema.Schema, error) {
	const name = "service.schema.json"
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(manifestSchema))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource(name, document); err != nil {
		return nil, err
	}
	return compiler.Compile(name)
}

// schemaError returns one error for each place of a manifest that the schema
// refuses.
func schemaError(name string, err error) error {
	invalid, ok := errors.AsType[*jsonschema.ValidationError](err)
	if !ok {
		return fmt.Errorf("%s: %w", name, err)
	}
	printer := message.NewPrinter(language.English)
	var places []error
	var collect func(*jsonschema.ValidationError)
	collect = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			place := strings.Join(append([]string{name}, e.InstanceLocation...), ": ")
			places = append(places, fmt.Errorf("%s: %s", place, e.ErrorKind.LocalizedString(printer)))
		}
		for _, cause := range e.Causes {
			collect(cause)
		}
	}
	collect(invalid)
	return errors.Join(places...)
}
