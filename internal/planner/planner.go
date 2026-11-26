// Package planner answers "can this GPU request run right now, and where?"
// using a best-fit strategy that minimises fragmentation.
package planner

import (
	"fmt"
	"sort"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

// Request describes the resources a job needs.
type Request struct {
	GPUs      int    // total GPUs
	Nodes     int    // 0 = let the planner decide; N>1 = exactly N nodes
	Partition string // "" = any
	GPUType   string // "" = any (case-insensitive match)
}

// Slot is GPUs reserved on one node.
type Slot struct {
	Node string
	GPUs int
}

// Result is the planner's verdict.
type Result struct {
	Fits        bool
	Placement   []Slot
	Reason      string // why it does not fit (empty when it does)
	FreeGPUs    int    // free GPUs on usable nodes
	UsableNodes int
}

// Fit decides whether req can start immediately. unhealthy maps node name to a
// reason (for example "xid:79") and excludes those nodes even if Slurm still
// reports them as schedulable.
func Fit(nodes []slurm.Node, unhealthy map[string]string, req Request) Result {
	if req.GPUs <= 0 {
		return Result{Reason: "gpus must be greater than 0"}
	}
	if req.Nodes < 0 {
		return Result{Reason: "nodes must not be negative"}
	}

	var cand []slurm.Node
	free, maxCap := 0, 0
	for _, n := range nodes {
		if !n.Schedulable() || n.GPUsTotal == 0 || !n.InPartition(req.Partition) {
			continue
		}
		if req.GPUType != "" && !equalFold(n.GPUType, req.GPUType) {
			continue
		}
		if _, bad := unhealthy[n.Name]; bad {
			continue
		}
		cand = append(cand, n)
		free += n.GPUsFree()
		if n.GPUsTotal > maxCap {
			maxCap = n.GPUsTotal
		}
	}
	res := Result{FreeGPUs: free, UsableNodes: len(cand)}
	if len(cand) == 0 {
		res.Reason = "no schedulable GPU nodes match the partition, GPU type and health filters"
		return res
	}

	sizes, err := slotSizes(req, maxCap)
	if err != nil {
		res.Reason = err.Error()
		return res
	}

	if placement, ok := place(cand, sizes); ok {
		res.Fits, res.Placement = true, placement
		return res
	}
	res.Reason = explain(cand, sizes, free)
	return res
}

// slotSizes turns a request into the per-node GPU slots to place.
func slotSizes(req Request, maxCap int) ([]int, error) {
	switch {
	case req.Nodes > 1:
		if req.GPUs%req.Nodes != 0 {
			return nil, fmt.Errorf("%d GPUs cannot be split evenly across %d nodes", req.GPUs, req.Nodes)
		}
		per := req.GPUs / req.Nodes
		return repeat(per, req.Nodes), nil
	case req.Nodes == 1 || req.GPUs <= maxCap:
		return []int{req.GPUs}, nil
	default: // multi-node, planner chooses whole-node slots
		n := (req.GPUs + maxCap - 1) / maxCap
		sizes := repeat(maxCap, n)
		if rem := req.GPUs - maxCap*(n-1); rem > 0 {
			sizes[n-1] = rem
		}
		return sizes, nil
	}
}

func repeat(v, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// place assigns each slot to the unused node with the least sufficient free
// GPUs (best fit), placing the largest slots first.
func place(cand []slurm.Node, sizes []int) ([]Slot, bool) {
	sorted := append([]int(nil), sizes...)
	sort.Sort(sort.Reverse(sort.IntSlice(sorted)))

	byFit := append([]slurm.Node(nil), cand...)
	sort.Slice(byFit, func(i, j int) bool {
		fi, fj := byFit[i].GPUsFree(), byFit[j].GPUsFree()
		if fi != fj {
			return fi < fj
		}
		return byFit[i].Name < byFit[j].Name
	})

	used := make(map[string]bool)
	var out []Slot
	for _, size := range sorted {
		found := false
		for _, n := range byFit {
			if used[n.Name] || n.GPUsFree() < size {
				continue
			}
			used[n.Name] = true
			out = append(out, Slot{Node: n.Name, GPUs: size})
			found = true
			break
		}
		if !found {
			return nil, false
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out, true
}

func explain(cand []slurm.Node, sizes []int, free int) string {
	need := 0
	for _, s := range sizes {
		need += s
	}
	if free < need {
		return fmt.Sprintf("only %d GPUs are free on usable nodes, need %d", free, need)
	}
	largest := 0
	for _, s := range sizes {
		if s > largest {
			largest = s
		}
	}
	qualifying, mostFree := 0, 0
	for _, n := range cand {
		if f := n.GPUsFree(); f >= largest {
			qualifying++
		}
		if f := n.GPUsFree(); f > mostFree {
			mostFree = f
		}
	}
	if len(sizes) == 1 {
		return fmt.Sprintf("need %d GPUs on one node but the most free on a single node is %d (%d free in total, fragmented)", need, mostFree, free)
	}
	return fmt.Sprintf("need %d nodes with %d GPUs free each but only %d qualify (%d free GPUs in total, fragmented)", len(sizes), largest, qualifying, free)
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}
