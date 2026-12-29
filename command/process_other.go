//go:build !unix

package command

import "os/exec"

// There is no process group to signal here: the program alone is ended, at once.

func alone(*exec.Cmd) {}

func terminate(cmd *exec.Cmd) { kill(cmd) }

func kill(cmd *exec.Cmd) { _ = cmd.Process.Kill() }
