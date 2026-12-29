//go:build unix && !linux

package main

import "syscall"

func withServer(*syscall.SysProcAttr) {}
