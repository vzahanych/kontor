// Package contracts writes the Go messages of the contracts of a project.
package contracts

import (
	"kontor/command/internal/messages"
	"kontor/command/internal/project"
)

// Generate returns the files by their names relative to the project.
func Generate(p *project.Project) (map[string][]byte, error) {
	plugin, err := messages.New(p, p.Contracts, p.ContractFiles)
	if err != nil {
		return nil, err
	}
	return messages.Write(plugin)
}
