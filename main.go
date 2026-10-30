package main

import (
	"fmt"
	"os"

	"github.com/lfhy/compactfs/cmd"
)

func main() {
	if err := cmd.Main(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
