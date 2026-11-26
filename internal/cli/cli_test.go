package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func run(t *testing.T, stdin string, args ...string) (code int, out, errOut string) {
	t.Helper()
	var o, e bytes.Buffer
	code = Run(context.Background(), append([]string{"--fake"}, args...), strings.NewReader(stdin), &o, &e, func(string) string { return "" })
	return code, o.String(), e.String()
}

func TestNodesJSONShowsHealthAndDrain(t *testing.T) {
	code, out, _ := run(t, "", "nodes", "-o", "json")
	if code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	var nodes []nodeView
	if err := json.Unmarshal([]byte(out), &nodes); err != nil {
		t.Fatal(err)
	}
	by := map[string]nodeView{}
	for _, n := range nodes {
		by[n.Name] = n
	}
	if by["gpu-02"].Health != "xid:63" || by["gpu-02"].GPUsFree != 5 {
		t.Errorf("gpu-02 should be flagged unhealthy with 5 free: %+v", by["gpu-02"])
	}
	if !strings.Contains(by["gpu-04"].State, "DRAIN") || by["gpu-04"].Reason == "" {
		t.Errorf("gpu-04 should be drained with a reason: %+v", by["gpu-04"])
	}
}

func TestNodesAvailableFilter(t *testing.T) {
	_, out, _ := run(t, "", "nodes", "--available", "-o", "json")
	var nodes []nodeView
	_ = json.Unmarshal([]byte(out), &nodes)
	if len(nodes) != 1 || nodes[0].Name != "gpu-03" {
		t.Errorf("only gpu-03 is schedulable, healthy and has free GPUs: %+v", nodes)
	}
}

func TestFitExitCodes(t *testing.T) {
	// gpu-02 has 5 free GPUs but is unhealthy, so a 4-GPU job lands on gpu-03.
	code, out, _ := run(t, "", "fit", "--gpus", "4", "-o", "json")
	if code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	var v fitView
	_ = json.Unmarshal([]byte(out), &v)
	if !v.Fits || len(v.Placement) != 1 || v.Placement[0].Node != "gpu-03" {
		t.Errorf("unexpected placement: %+v", v)
	}

	code, out, _ = run(t, "", "fit", "--gpus", "16")
	if code != ExitNoFit || !strings.Contains(out, "does not fit now") {
		t.Errorf("16 GPUs should not fit: code=%d out=%q", code, out)
	}
}

func TestFitRequiresGPUs(t *testing.T) {
	if code, _, _ := run(t, "", "fit"); code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
}

func TestDrainRefusesWhenJobsRunning(t *testing.T) {
	code, _, errOut := run(t, "", "drain", "gpu-01", "--reason", "maintenance")
	if code != ExitError || !strings.Contains(errOut, "1001") {
		t.Errorf("drain should be refused and name job 1001: code=%d err=%q", code, errOut)
	}
	// flags may follow the positional argument
	code, out, _ := run(t, "", "drain", "gpu-03", "--reason", "swap PSU")
	if code != ExitOK || !strings.Contains(out, "draining gpu-03") {
		t.Errorf("drain of idle node failed: code=%d out=%q", code, out)
	}
}

func TestDrainRequiresReason(t *testing.T) {
	if code, _, _ := run(t, "", "drain", "gpu-03"); code != ExitUsage {
		t.Errorf("exit = %d, want usage error", code)
	}
}

func TestSubmitDryRunFromStdin(t *testing.T) {
	spec := "name: t\ngpus: 16\nnodes: 2\ntime: 1h\ncommand: echo hi\n"
	code, out, _ := run(t, spec, "submit", "-f", "-", "--dry-run")
	if code != ExitOK || !strings.Contains(out, "will queue") {
		t.Errorf("16-GPU job should queue on the demo cluster: code=%d out=%q", code, out)
	}
	spec = "name: t\ngpus: 4\ntime: 1h\ncommand: echo hi\n"
	_, out, _ = run(t, spec, "submit", "-f", "-", "--dry-run")
	if !strings.Contains(out, "can start now on gpu-03(4)") {
		t.Errorf("4-GPU job should fit on gpu-03: %q", out)
	}
}

func TestSubmitFileRejectsBadSpec(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.yaml")
	_ = os.WriteFile(path, []byte("name: x\ncommand: y\ntime: 1h\nbogus: 1\n"), 0o600)
	if code, _, errOut := run(t, "", "submit", "-f", path); code != ExitError || errOut == "" {
		t.Errorf("bad spec should fail with a message: code=%d err=%q", code, errOut)
	}
}

func TestWatchTerminalJobExitCode(t *testing.T) {
	// Fake clusters are per-invocation, so cancel and watch within one process
	// is covered by the fake's own semantics; here a pending job never ends,
	// so use a context that expires.
	ctx, cancel := context.WithTimeout(context.Background(), 300_000_000)
	defer cancel()
	var o, e bytes.Buffer
	code := Run(ctx, []string{"--fake", "watch", "--interval", "50ms", "1003"}, strings.NewReader(""), &o, &e, func(string) string { return "" })
	if code != 130 || !strings.Contains(o.String(), "PENDING (Resources)") {
		t.Errorf("watch should print the pending reason then stop on cancel: code=%d out=%q", code, o.String())
	}
}

func TestCancelAndJobsFilter(t *testing.T) {
	code, out, _ := run(t, "", "cancel", "1003")
	if code != ExitOK || !strings.Contains(out, "cancelled job 1003") {
		t.Errorf("cancel failed: %d %q", code, out)
	}
	code, _, errOut := run(t, "", "cancel", "9999")
	if code != ExitError || !strings.Contains(errOut, "9999") {
		t.Errorf("cancelling a missing job should error: %d %q", code, errOut)
	}
	_, out, _ = run(t, "", "jobs", "--state", "pending", "-o", "json")
	var jobs []jobView
	_ = json.Unmarshal([]byte(out), &jobs)
	if len(jobs) != 1 || jobs[0].ID != 1003 || jobs[0].Reason != "Resources" {
		t.Errorf("state filter should be case-insensitive: %+v", jobs)
	}
}

func TestMissingTokenIsUsageError(t *testing.T) {
	var o, e bytes.Buffer
	code := Run(context.Background(), []string{"nodes"}, strings.NewReader(""), &o, &e, func(string) string { return "" })
	if code != ExitUsage || !strings.Contains(e.String(), "GPUQ_TOKEN") {
		t.Errorf("code=%d err=%q", code, e.String())
	}
}

func TestUnknownCommandAndVersion(t *testing.T) {
	if code, _, _ := run(t, "", "bogus"); code != ExitUsage {
		t.Errorf("unknown command exit = %d", code)
	}
	if code, out, _ := run(t, "", "version"); code != ExitOK || !strings.HasPrefix(out, "gpuq ") {
		t.Errorf("version: %d %q", code, out)
	}
}
