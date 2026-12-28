package manager

import (
	"context"
	"errors"
	"flag"
	"io"
)

type commandDependencies struct {
	runOperator func(context.Context, Options) error
	getenv      func(string) string
}

// Main runs the long-running Operator process.
func Main(ctx context.Context, args []string, stderr io.Writer) error {
	return execute(ctx, args, stderr, commandDependencies{
		runOperator: Run,
		getenv:      defaultGetenv,
	})
}

func execute(ctx context.Context, args []string, stderr io.Writer, deps commandDependencies) error {
	opts, err := parseRunOptions(args, stderr, deps.getenv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return deps.runOperator(ctx, opts)
}
