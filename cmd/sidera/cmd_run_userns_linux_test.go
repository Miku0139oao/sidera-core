//go:build linux

package main

import (
	"os/exec"
	"syscall"
	"testing"
)

func TestUsernsExitCode(t *testing.T) {
	t.Run("signaled", func(t *testing.T) {
		err := exec.Command("/bin/sh", "-c", "kill -TERM $$").Run()
		exitError, loaded := err.(*exec.ExitError)
		if !loaded {
			t.Fatalf("expected *exec.ExitError, got %T (%v)", err, err)
		}
		expected := 128 + int(syscall.SIGTERM)
		if got := usernsExitCode(exitError); got != expected {
			t.Fatalf("expected %d, got %d", expected, got)
		}
	})
	t.Run("exited", func(t *testing.T) {
		err := exec.Command("/bin/sh", "-c", "exit 3").Run()
		exitError, loaded := err.(*exec.ExitError)
		if !loaded {
			t.Fatalf("expected *exec.ExitError, got %T (%v)", err, err)
		}
		if got := usernsExitCode(exitError); got != 3 {
			t.Fatalf("expected 3, got %d", got)
		}
	})
}
