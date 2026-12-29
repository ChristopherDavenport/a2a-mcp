package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// write writes v, or the JSON of it, to a file.
func write(t *testing.T, v any) string {
	t.Helper()
	data, ok := v.(string)
	if !ok {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		data = string(b)
	}
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTheCommandLine(t *testing.T) {
	agents := write(t, `{}`)
	for _, c := range []struct {
		args          []string
		status        int
		out, errOrOut string
	}{
		{args: nil, status: 2, errOrOut: "Usage: a2a-mcp <command>"},
		{args: []string{"nope"}, status: 2, errOrOut: "Usage:"},
		{args: []string{agents}, status: 2, errOrOut: "Usage:"},
		{args: []string{"help"}, out: "Usage:"},
		{args: []string{"--help"}, out: "Usage:"},
		{args: []string{"version"}, out: "a2a-mcp "},
		{args: []string{"version", "x"}, status: 2, errOrOut: "Usage:"},
		{args: []string{"serve"}, status: 2, errOrOut: "Usage:"},
		{args: []string{"serve", "--config", agents, "x"}, status: 2, errOrOut: "Usage:"},
		{args: []string{"serve", "--nope"}, status: 2, errOrOut: "-nope"},
		{args: []string{"serve", "-h"}, errOrOut: "-config"},
		{args: []string{"serve", "--config", agents}, status: 1, errOrOut: "a2a-mcp: " + agents + ": no agents and no kinds"},
		{args: []string{"serve", "--config", agents + ".none"}, status: 1, errOrOut: "no such file"},
	} {
		var out, errw strings.Builder
		if got := run(c.args, &out, &errw); got != c.status {
			t.Errorf("%q: status %d, want %d", c.args, got, c.status)
		}
		if !strings.Contains(out.String(), c.out) || c.out == "" && out.Len() > 0 {
			t.Errorf("%q: stdout %q", c.args, out.String())
		}
		if !strings.Contains(errw.String(), c.errOrOut) {
			t.Errorf("%q: stderr %q", c.args, errw.String())
		}
	}
}
