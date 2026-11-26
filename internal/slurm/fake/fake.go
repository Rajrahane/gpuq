// Package fake is an in-memory slurm.Client used for demos (gpuq --fake) and
// tests. Its scheduler is deliberately naive: first-fit, no priorities.
package fake

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

type job struct {
	slurm.Job
	alloc map[string]int // node -> GPUs
}

// Cluster is a thread-safe fake Slurm cluster.
type Cluster struct {
	mu     sync.Mutex
	nodes  []slurm.Node
	jobs   []*job
	nextID int64
	now    func() time.Time
}

var _ slurm.Client = (*Cluster)(nil)

// NewDemo returns a small H100 cluster in an interesting state: one full node,
// one partly used node, one idle node, one drained node and a pending job.
func NewDemo() *Cluster {
	mk := func(name string, states ...string) slurm.Node {
		return slurm.Node{
			Name: name, States: states, Partitions: []string{"gpu"},
			CPUs: 128, MemoryMB: 2 << 20, GPUType: "h100", GPUsTotal: 8,
		}
	}
	c := &Cluster{
		nodes: []slurm.Node{
			mk("gpu-01", "ALLOCATED"),
			mk("gpu-02", "MIXED"),
			mk("gpu-03", "IDLE"),
			mk("gpu-04", "IDLE", "DRAIN"),
		},
		nextID: 1004,
		now:    time.Now,
	}
	c.nodes[3].Reason = "xid 79 (GPU fell off the bus)"
	t := c.now().Add(-3 * time.Hour)
	c.jobs = []*job{
		{Job: slurm.Job{ID: 1001, Name: "pretrain-70b", User: "alice", Partition: "gpu", State: "RUNNING", Nodes: "gpu-01", GPUs: 8, TimeLimit: 12 * time.Hour, Submitted: t}, alloc: map[string]int{"gpu-01": 8}},
		{Job: slurm.Job{ID: 1002, Name: "eval-sweep", User: "bob", Partition: "gpu", State: "RUNNING", Nodes: "gpu-02", GPUs: 3, TimeLimit: 2 * time.Hour, Submitted: t}, alloc: map[string]int{"gpu-02": 3}},
		{Job: slurm.Job{ID: 1003, Name: "finetune-16", User: "carol", Partition: "gpu", State: "PENDING", Reason: "Resources", GPUs: 16, TimeLimit: 6 * time.Hour, Submitted: t.Add(time.Hour)}},
	}
	c.recount()
	return c
}

// DemoUnhealthy lists nodes the demo health source should flag.
func DemoUnhealthy() map[string]string { return map[string]string{"gpu-02": "xid:63"} }

func (c *Cluster) recount() {
	used := map[string]int{}
	for _, j := range c.jobs {
		if j.State == "RUNNING" {
			for n, g := range j.alloc {
				used[n] += g
			}
		}
	}
	for i := range c.nodes {
		c.nodes[i].GPUsUsed = used[c.nodes[i].Name]
	}
}

// Nodes implements slurm.Client.
func (c *Cluster) Nodes(context.Context) ([]slurm.Node, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]slurm.Node(nil), c.nodes...), nil
}

// Jobs implements slurm.Client.
func (c *Cluster) Jobs(context.Context) ([]slurm.Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]slurm.Job, 0, len(c.jobs))
	for _, j := range c.jobs {
		out = append(out, j.Job)
	}
	return out, nil
}

// Job implements slurm.Client.
func (c *Cluster) Job(_ context.Context, id int64) (slurm.Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, j := range c.jobs {
		if j.ID == id {
			return j.Job, nil
		}
	}
	return slurm.Job{}, fmt.Errorf("job %d: %w", id, slurm.ErrNotFound)
}

// Submit implements slurm.Client. The job starts immediately if it fits.
func (c *Cluster) Submit(_ context.Context, req slurm.SubmitRequest) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.TrimSpace(req.Name) == "" {
		return 0, fmt.Errorf("job name is required")
	}
	id := c.nextID
	c.nextID++
	j := &job{Job: slurm.Job{
		ID: id, Name: req.Name, User: "you", Partition: req.Partition,
		State: "PENDING", Reason: "Resources", GPUs: req.GPUs,
		TimeLimit: req.TimeLimit, Submitted: c.now(),
	}}
	if alloc := c.firstFit(req); alloc != nil {
		j.alloc = alloc
		j.State, j.Reason = "RUNNING", ""
		names := make([]string, 0, len(alloc))
		for n := range alloc {
			names = append(names, n)
		}
		sort.Strings(names)
		j.Nodes = strings.Join(names, ",")
	}
	c.jobs = append(c.jobs, j)
	c.recount()
	return id, nil
}

func (c *Cluster) firstFit(req slurm.SubmitRequest) map[string]int {
	nodes := req.Nodes
	if nodes < 1 {
		nodes = 1
	}
	if req.GPUs == 0 {
		return nil
	}
	per := req.GPUs / nodes
	alloc := map[string]int{}
	for _, n := range c.nodes {
		if len(alloc) == nodes {
			break
		}
		if n.Schedulable() && n.InPartition(req.Partition) && n.GPUsFree() >= per {
			alloc[n.Name] = per
		}
	}
	if len(alloc) < nodes {
		return nil
	}
	return alloc
}

// Cancel implements slurm.Client.
func (c *Cluster) Cancel(_ context.Context, id int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, j := range c.jobs {
		if j.ID == id {
			if j.Terminal() {
				return fmt.Errorf("job %d is already %s", id, j.State)
			}
			j.State, j.Reason, j.alloc = "CANCELLED", "", nil
			c.recount()
			return nil
		}
	}
	return fmt.Errorf("job %d: %w", id, slurm.ErrNotFound)
}

// SetNodeState implements slurm.Client.
func (c *Cluster) SetNodeState(_ context.Context, name string, action slurm.NodeAction, reason string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.nodes {
		n := &c.nodes[i]
		if n.Name != name {
			continue
		}
		var kept []string
		for _, s := range n.States {
			if !strings.EqualFold(s, "DRAIN") {
				kept = append(kept, s)
			}
		}
		if action == slurm.ActionDrain {
			kept = append(kept, "DRAIN")
			n.Reason = reason
		} else {
			n.Reason = ""
		}
		n.States = kept
		return nil
	}
	return fmt.Errorf("node %q: %w", name, slurm.ErrNotFound)
}
