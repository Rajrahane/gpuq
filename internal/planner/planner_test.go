package planner

import (
	"reflect"
	"testing"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

func node(name string, total, used int, states ...string) slurm.Node {
	if len(states) == 0 {
		states = []string{"IDLE"}
	}
	return slurm.Node{Name: name, States: states, Partitions: []string{"gpu"}, GPUType: "h100", GPUsTotal: total, GPUsUsed: used}
}

func TestFit(t *testing.T) {
	cluster := []slurm.Node{
		node("gpu-01", 8, 8, "ALLOCATED"),
		node("gpu-02", 8, 3, "MIXED"),
		node("gpu-03", 8, 0),
		node("gpu-04", 8, 0, "IDLE", "DRAIN"),
	}
	tests := []struct {
		name      string
		nodes     []slurm.Node
		unhealthy map[string]string
		req       Request
		fits      bool
		want      []Slot
	}{
		{"best fit picks fullest node that fits", cluster, nil, Request{GPUs: 4}, true, []Slot{{"gpu-02", 4}}},
		{"unhealthy node is skipped", cluster, map[string]string{"gpu-02": "xid:63"}, Request{GPUs: 4}, true, []Slot{{"gpu-03", 4}}},
		{"whole node", cluster, nil, Request{GPUs: 8}, true, []Slot{{"gpu-03", 8}}},
		{"multi-node explicit does not fit", cluster, nil, Request{GPUs: 16, Nodes: 2}, false, nil},
		{"multi-node auto needs whole nodes", cluster, nil, Request{GPUs: 16}, false, nil},
		{"fragmented single node", cluster, nil, Request{GPUs: 6}, true, []Slot{{"gpu-03", 6}}},
		{"drained node never used", []slurm.Node{node("gpu-04", 8, 0, "IDLE", "DRAIN")}, nil, Request{GPUs: 1}, false, nil},
		{"wrong gpu type", cluster, nil, Request{GPUs: 1, GPUType: "a100"}, false, nil},
		{"gpu type is case-insensitive", cluster, nil, Request{GPUs: 8, GPUType: "H100"}, true, []Slot{{"gpu-03", 8}}},
		{"partition filter", cluster, nil, Request{GPUs: 1, Partition: "cpu"}, false, nil},
		{"zero gpus rejected", cluster, nil, Request{GPUs: 0}, false, nil},
		{"uneven split rejected", cluster, nil, Request{GPUs: 7, Nodes: 2}, false, nil},
		{
			"multi-node auto fits on two idle nodes",
			[]slurm.Node{node("a", 8, 0), node("b", 8, 0), node("c", 8, 8, "ALLOCATED")},
			nil, Request{GPUs: 16}, true, []Slot{{"a", 8}, {"b", 8}},
		},
		{
			"multi-node with remainder slot",
			[]slurm.Node{node("a", 8, 0), node("b", 8, 5)},
			nil, Request{GPUs: 11}, true, []Slot{{"a", 8}, {"b", 3}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := Fit(tc.nodes, tc.unhealthy, tc.req)
			if res.Fits != tc.fits {
				t.Fatalf("Fits = %v (reason %q), want %v", res.Fits, res.Reason, tc.fits)
			}
			if tc.fits && !reflect.DeepEqual(res.Placement, tc.want) {
				t.Errorf("placement = %v, want %v", res.Placement, tc.want)
			}
			if !tc.fits && res.Reason == "" {
				t.Error("non-fit must explain itself")
			}
		})
	}
}

func TestFragmentationReason(t *testing.T) {
	nodes := []slurm.Node{node("a", 8, 4), node("b", 8, 4)}
	res := Fit(nodes, nil, Request{GPUs: 6})
	if res.Fits {
		t.Fatal("should not fit")
	}
	if res.FreeGPUs != 8 || res.UsableNodes != 2 {
		t.Errorf("accounting wrong: %+v", res)
	}
	if want := "fragmented"; !contains(res.Reason, want) {
		t.Errorf("reason %q should mention %q", res.Reason, want)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
