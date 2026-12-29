package command

import "syscall"

// withServer has the kernel end the program when the server is killed, which then
// ends nothing itself. The kernel goes by the thread that started the program, so
// start keeps that one.
func withServer(attr *syscall.SysProcAttr) { attr.Pdeathsig = syscall.SIGTERM }
