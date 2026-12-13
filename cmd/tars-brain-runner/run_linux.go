//go:build linux

package main

import (
	"fmt"
	"os"
	"syscall"
)

func redirectStdinToDevNull() error {
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return fmt.Errorf("open %s: %w", os.DevNull, err)
	}
	defer devNull.Close()

	if err := syscall.Dup3(int(devNull.Fd()), 0, 0); err != nil {
		return fmt.Errorf("dup3 stdin to /dev/null: %w", err)
	}
	return nil
}

func execBinary(bin string, argv []string, env []string) error {
	return syscall.Exec(bin, argv, env)
}
