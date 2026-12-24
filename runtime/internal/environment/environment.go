// Package environment reads the settings of the environment that more than
// one package needs.
package environment

import (
	"cmp"
	"encoding/json/v2"
	"fmt"
	"os"
	"slices"
)

const defaultFile = "/etc/kontor/environment.json"

// Tenants returns the tenants of the environment in the order of their names.
// An empty file name stands for the place of the settings file in a pod.
func Tenants(file string) ([]string, error) {
	file = cmp.Or(file, defaultFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	// The file has further keys, which belong to other packages.
	var settings struct {
		Tenants []string `json:"tenants"`
	}
	if err := json.Unmarshal(data, &settings); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	tenants := slices.Sorted(slices.Values(settings.Tenants))
	if len(tenants) == 0 || tenants[0] == "" || len(slices.Compact(slices.Clone(tenants))) != len(tenants) {
		return nil, fmt.Errorf("the tenants %q in %s are no list of different names", tenants, file)
	}
	return tenants, nil
}
