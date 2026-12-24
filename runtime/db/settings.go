package db

import (
	"encoding/json/v2"
	"fmt"
	"net"
	"os"
)

const environmentFile = "/etc/kontor/environment.json"

// environment holds the settings of the environment that the package reads.
// The file has further keys, which belong to other packages.
type environment struct {
	Database struct {
		Poolers map[string]string `json:"poolers"`
	} `json:"database"`
}

// load returns the host name and the port of the pooler of the database.
func load(file, database string) (host, port string, err error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return "", "", fmt.Errorf("db: %w", err)
	}
	var env environment
	if err := json.Unmarshal(data, &env); err != nil {
		return "", "", fmt.Errorf("db: %s: %w", file, err)
	}
	address, ok := env.Database.Poolers[database]
	if !ok {
		return "", "", fmt.Errorf("db: %s names no pooler for the database %s", file, database)
	}
	host, port, err = net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return "", "", fmt.Errorf("db: the address of the pooler %q is no host name with a port", address)
	}
	return host, port, nil
}
