package spec

import (
	"strings"
	"testing"
	"time"
)

const good = `
name: llama-train
partition: gpu
gpus: 16
gpu_type: h100
nodes: 2
time: 1d2h
workdir: /home/me/train
env:
  NCCL_DEBUG: INFO
command: |
  srun python train.py
`

func TestParseAndConvert(t *testing.T) {
	s, err := Parse(strings.NewReader(good), "fallback")
	if err != nil {
		t.Fatal(err)
	}
	req, err := s.ToRequest()
	if err != nil {
		t.Fatal(err)
	}
	if req.Name != "llama-train" || req.GPUs != 16 || req.Nodes != 2 || req.TimeLimit != 26*time.Hour {
		t.Errorf("bad request: %+v", req)
	}
	if !strings.HasPrefix(req.Script, "#!/bin/bash\nset -euo pipefail\n") || !strings.HasSuffix(req.Script, "train.py\n") {
		t.Errorf("script not normalised: %q", req.Script)
	}
	if req.Env["NCCL_DEBUG"] != "INFO" {
		t.Errorf("env lost: %v", req.Env)
	}
}

func TestDefaultNameAndShebangKept(t *testing.T) {
	s, err := Parse(strings.NewReader("gpus: 1\ntime: 10m\ncommand: |\n  #!/usr/bin/env python3\n  print(1)\n"), "from-file")
	if err != nil {
		t.Fatal(err)
	}
	req, _ := s.ToRequest()
	if req.Name != "from-file" || !strings.HasPrefix(req.Script, "#!/usr/bin/env python3") {
		t.Errorf("unexpected: %+v", req)
	}
}

func TestRejects(t *testing.T) {
	tests := map[string]string{
		"unknown field":   "name: a\ncommand: x\ntime: 1h\nbogus: 1\n",
		"missing command": "name: a\ntime: 1h\n",
		"missing time":    "name: a\ncommand: x\n",
		"bad time":        "name: a\ncommand: x\ntime: soon\n",
		"uneven split":    "name: a\ncommand: x\ntime: 1h\ngpus: 7\nnodes: 2\n",
		"negative gpus":   "name: a\ncommand: x\ntime: 1h\ngpus: -1\n",
	}
	for name, in := range tests {
		if _, err := Parse(strings.NewReader(in), ""); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestParseDuration(t *testing.T) {
	ok := map[string]time.Duration{
		"90m":   90 * time.Minute,
		"4h":    4 * time.Hour,
		"1d":    24 * time.Hour,
		"2d3h":  51 * time.Hour,
		"1h30m": 90 * time.Minute,
	}
	for in, want := range ok {
		got, err := ParseDuration(in)
		if err != nil || got != want {
			t.Errorf("ParseDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0m", "abc", "-1h"} {
		if _, err := ParseDuration(in); err == nil {
			t.Errorf("ParseDuration(%q) should fail", in)
		}
	}
}
