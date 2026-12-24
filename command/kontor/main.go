// Command kontor works on the Kontor project in the current folder.
//
// The settings below hold the subcommands that open a connection to the
// cryptography rules of a service.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"kontor/command/internal/gen"
	"kontor/command/internal/operator"
	"kontor/command/internal/repositories"
)

const usage = `usage: kontor gen
       kontor login [-provider NAME] ENVIRONMENT
       kontor events -env NAME -service NAME -tenant NAME [ACTION]
`

func main() {
	repositories.RunTool()
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, operator.ErrUsage) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	switch {
	case len(args) == 1 && args[0] == "gen":
		return generate(".")
	case len(args) > 0 && (args[0] == "login" || args[0] == "events"):
		return act(args[0], args[1:])
	}
	fmt.Fprint(os.Stderr, usage)
	return operator.ErrUsage
}

func act(subcommand string, args []string) error {
	cache, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	command := &operator.Command{Root: ".", Cache: cache, In: os.Stdin, Out: os.Stdout, Err: os.Stderr, Browse: operator.Browse}
	if subcommand == "login" {
		return command.Login(ctx, args)
	}
	return command.Events(ctx, args)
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
