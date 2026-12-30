//go:build unix && !linux

package command

import "syscall"

func withServer(*syscall.SysProcAttr) {}
