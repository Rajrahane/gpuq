package slurm

import (
	"reflect"
	"testing"
)

func TestParseGRES(t *testing.T) {
	tests := []struct {
		in    string
		count int
		typ   string
	}{
		{"gpu:8", 8, ""},
		{"gpu:h100:8", 8, "h100"},
		{"gpu:h100:8(S:0-1)", 8, "h100"},
		{"gpu:h100:2(IDX:0-1),shard:4", 2, "h100"},
		{"gpu:0(IDX:N/A)", 0, ""},
		{"gres/gpu:a100:4", 4, "a100"},
		{"gpu", 1, ""},
		{"shard:4", 0, ""},
		{"", 0, ""},
	}
	for _, tc := range tests {
		c, ty := ParseGRES(tc.in)
		if c != tc.count || ty != tc.typ {
			t.Errorf("ParseGRES(%q) = (%d,%q), want (%d,%q)", tc.in, c, ty, tc.count, tc.typ)
		}
	}
}

func TestParseTRESGPUs(t *testing.T) {
	tests := map[string]int{
		"cpu=8,mem=64G,node=1,gres/gpu=8":       8,
		"cpu=8,gres/gpu=16,gres/gpu:h100=16":    16, // no double counting
		"cpu=8,gres/gpu:h100=4,gres/gpu:a100=4": 8,
		"cpu=8,mem=1G":                          0,
		"":                                      0,
	}
	for in, want := range tests {
		if got := ParseTRESGPUs(in); got != want {
			t.Errorf("ParseTRESGPUs(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestExpandHostlist(t *testing.T) {
	tests := []struct {
		in   string
		want []string
		bad  bool
	}{
		{"gpu-01", []string{"gpu-01"}, false},
		{"gpu-[01-03]", []string{"gpu-01", "gpu-02", "gpu-03"}, false},
		{"gpu-[1-2,5],login1", []string{"gpu-1", "gpu-2", "gpu-5", "login1"}, false},
		{"rack[1-2]-n[01-02]", []string{"rack1-n01", "rack1-n02", "rack2-n01", "rack2-n02"}, false},
		{"n[08-10]", []string{"n08", "n09", "n10"}, false},
		{"", nil, false},
		{"gpu-[1-", nil, true},
		{"gpu-[3-1]", nil, true},
	}
	for _, tc := range tests {
		got, err := ExpandHostlist(tc.in)
		if (err != nil) != tc.bad {
			t.Errorf("ExpandHostlist(%q) err=%v, wantErr=%v", tc.in, err, tc.bad)
			continue
		}
		if !tc.bad && !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ExpandHostlist(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestNodeHelpers(t *testing.T) {
	n := Node{States: []string{"IDLE", "DRAIN"}, GPUsTotal: 8, GPUsUsed: 10, Partitions: []string{"gpu"}}
	if !n.Drained() || n.Schedulable() || n.GPUsFree() != 0 {
		t.Errorf("unexpected node helper results: %+v", n)
	}
	if !n.InPartition("") || !n.InPartition("gpu") || n.InPartition("cpu") {
		t.Error("InPartition wrong")
	}
}

func TestJobTerminal(t *testing.T) {
	for _, s := range []string{"COMPLETED", "failed", "CANCELLED", "TIMEOUT"} {
		if !(Job{State: s}).Terminal() {
			t.Errorf("%s should be terminal", s)
		}
	}
	for _, s := range []string{"PENDING", "RUNNING", ""} {
		if (Job{State: s}).Terminal() {
			t.Errorf("%s should not be terminal", s)
		}
	}
}
