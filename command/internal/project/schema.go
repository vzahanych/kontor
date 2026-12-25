package project

import (
	"crypto/sha512"
	"embed"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"google.golang.org/protobuf/types/descriptorpb"
)

// sources holds the files that contracts import from outside of a project.
// The packages with their messages do not contain the sources.
//
//go:embed imports
var sources embed.FS

// schemas returns the name of the version of each file in set, which an event
// carries in the header ce_dataschema. The version is a digest of the file and
// of every file that it imports. The files of Protocol Buffers itself have
// none.
func schemas(root string, files []string, set *descriptorpb.FileDescriptorSet) (map[string]string, error) {
	names := map[string]string{}
	// lines holds for each file its own line and the ones of its imports, as
	// sha384sum prints them, by the names of the files.
	lines := map[string]map[string]string{}
	for _, file := range set.File {
		name := file.GetName()
		if strings.HasPrefix(name, "google/protobuf/") {
			continue
		}
		content, err := source(root, files, name)
		if err != nil {
			return nil, err
		}
		lines[name] = map[string]string{name: fmt.Sprintf("%x  %s\n", sha512.Sum384(content), name)}
		for _, imported := range file.Dependency {
			maps.Copy(lines[name], lines[imported])
		}
		var list strings.Builder
		for _, path := range slices.Sorted(maps.Keys(lines[name])) {
			list.WriteString(lines[name][path])
		}
		digest := sha512.Sum384([]byte(list.String()))
		contract := strings.ReplaceAll(strings.TrimSuffix(name, ".proto"), "/", ".")
		names[name] = "kontor:" + contract + "/" + hex.EncodeToString(digest[:16])
	}
	return names, nil
}

func source(root string, files []string, name string) ([]byte, error) {
	if slices.Contains(files, name) {
		return os.ReadFile(filepath.Join(root, name))
	}
	return sources.ReadFile(path.Join("imports", name))
}
