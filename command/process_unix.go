//go:build unix

package command

import (
	"os/exec"
	"syscall"
)

// alone gives the program a process group of its own, with what it starts: a
// terminal's interrupt is this server's to act on, and one signal ends them all.
func alone(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	withServer(cmd.SysProcAttr)
}

func terminate(cmd *exec.Cmd) { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }

func kill(cmd *exec.Cmd) { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
