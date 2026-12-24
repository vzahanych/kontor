// Command kontor works on the Kontor project in the current folder.
package main

import (
	"fmt"
	"os"

	"kontor/command/internal/gen"
	"kontor/command/internal/repositories"
)

func main() {
	repositories.RunTool()
	if len(os.Args) != 2 || os.Args[1] != "gen" {
		fmt.Fprintln(os.Stderr, "usage: kontor gen")
		os.Exit(2)
	}
	if err := generate("."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func generate(root string) error {
	files, unused, err := gen.Files(root)
	if err != nil {
		return err
	}
	written, removed, err := gen.Write(root, files)
	for _, name := range written {
		fmt.Println("wrote", name)
	}
	for _, name := range removed {
		fmt.Println("removed", name)
	}
	for _, line := range unused {
		fmt.Println(line)
	}
	return err
}
