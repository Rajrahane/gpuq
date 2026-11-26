// Package slurm defines gpuq's domain model and the Client interface that
// every Slurm backend (slurmrestd, fake, a future slurm-client adapter) implements.
package slurm

import (
	"context"
	"errors"
	"strings"
	"time"
)

// ErrNotFound is returned when a job or node does not exist.
var ErrNotFound = errors.New("not found")

// NodeAction is an administrative state change applied to a node.
type NodeAction string

const (
	ActionDrain  NodeAction = "DRAIN"
	ActionResume NodeAction = "RESUME"
)

// Node is a Slurm compute node with GPU accounting.
type Node struct {
	Name       string
	States     []string
	Partitions []string
	CPUs       int
	MemoryMB   int64
	GPUType    string
	GPUsTotal  int
	GPUsUsed   int
	Reason     string
}

// HasState reports whether the node carries the given Slurm state flag.
func (n Node) HasState(s string) bool {
	for _, st := range n.States {
		if strings.EqualFold(st, s) {
			return true
		}
	}
	return false
}

// Drained reports whether the node is draining or drained.
func (n Node) Drained() bool {
	return n.HasState("DRAIN") || n.HasState("DRAINED") || n.HasState("DRAINING")
}

// Down reports whether the node is down or failing.
func (n Node) Down() bool {
	return n.HasState("DOWN") || n.HasState("FAIL") || n.HasState("FAILING") || n.HasState("NOT_RESPONDING")
}

// Schedulable reports whether Slurm will place new work on the node.
func (n Node) Schedulable() bool { return !n.Drained() && !n.Down() }

// GPUsFree returns GPUs not currently allocated (never negative).
func (n Node) GPUsFree() int {
	if f := n.GPUsTotal - n.GPUsUsed; f > 0 {
		return f
	}
	return 0
}

// InPartition reports whether the node belongs to partition p ("" matches all).
func (n Node) InPartition(p string) bool {
	if p == "" {
		return true
	}
	for _, x := range n.Partitions {
		if x == p {
			return true
		}
	}
	return false
}

// StateString renders states like Slurm's sinfo, e.g. "IDLE+DRAIN".
func (n Node) StateString() string { return strings.Join(n.States, "+") }

// Job is a Slurm job as seen by gpuq.
type Job struct {
	ID        int64
	Name      string
	User      string
	Partition string
	State     string
	Reason    string
	Nodes     string // Slurm hostlist expression, e.g. "gpu-[01-02]"
	GPUs      int
	TimeLimit time.Duration
	Submitted time.Time
}

// Terminal reports whether the job will never change state again.
func (j Job) Terminal() bool {
	switch strings.ToUpper(j.State) {
	case "COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "NODE_FAIL",
		"OUT_OF_MEMORY", "BOOT_FAIL", "DEADLINE", "PREEMPTED":
		return true
	}
	return false
}

// SubmitRequest describes a batch job to submit.
type SubmitRequest struct {
	Name        string
	Partition   string
	Script      string
	GPUs        int // total GPUs across all nodes
	GPUType     string
	Nodes       int
	CPUsPerTask int
	TimeLimit   time.Duration
	WorkDir     string
	Env         map[string]string
}

// Client is the narrow surface gpuq needs from a Slurm cluster. Keeping it
// small makes the planner and CLI testable without a live cluster.
type Client interface {
	Nodes(ctx context.Context) ([]Node, error)
	Jobs(ctx context.Context) ([]Job, error)
	Job(ctx context.Context, id int64) (Job, error)
	Submit(ctx context.Context, req SubmitRequest) (int64, error)
	Cancel(ctx context.Context, id int64) error
	SetNodeState(ctx context.Context, name string, action NodeAction, reason string) error
}
