package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Rajrahane/gpuq/internal/planner"
	"github.com/Rajrahane/gpuq/internal/slurm"
	"github.com/Rajrahane/gpuq/internal/spec"
	"github.com/Rajrahane/gpuq/internal/version"
)

// --- nodes -----------------------------------------------------------------

type nodeView struct {
	Name       string   `json:"name"`
	State      string   `json:"state"`
	Partitions []string `json:"partitions"`
	GPUType    string   `json:"gpu_type"`
	GPUsTotal  int      `json:"gpus_total"`
	GPUsFree   int      `json:"gpus_free"`
	Health     string   `json:"health"` // "ok", "unknown" or a reason such as "xid:63"
	Reason     string   `json:"reason,omitempty"`
}

func cmdNodes(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "nodes")
	format := fs.String("o", "table", "output format: table|json")
	partition := fs.String("partition", "", "only nodes in this partition")
	avail := fs.Bool("available", false, "only schedulable, healthy nodes that have free GPUs")
	if _, err := parseInterspersed(fs, args); err != nil {
		return err
	}
	if err := checkFormat(*format); err != nil {
		return err
	}

	nodes, err := e.client.Nodes(ctx)
	if err != nil {
		return err
	}
	bad := e.unhealthy(ctx)

	var views []nodeView
	for _, n := range nodes {
		if !n.InPartition(*partition) {
			continue
		}
		health := "unknown"
		if e.health != nil {
			health = "ok"
		}
		if r, isBad := bad[n.Name]; isBad {
			health = r
		}
		if *avail && (!n.Schedulable() || n.GPUsFree() == 0 || (health != "ok" && health != "unknown")) {
			continue
		}
		views = append(views, nodeView{
			Name: n.Name, State: n.StateString(), Partitions: n.Partitions, GPUType: n.GPUType,
			GPUsTotal: n.GPUsTotal, GPUsFree: n.GPUsFree(), Health: health, Reason: n.Reason,
		})
	}
	if *format == "json" {
		if views == nil {
			views = []nodeView{}
		}
		return writeJSON(e.out, views)
	}
	rows := make([][]string, 0, len(views))
	for _, v := range views {
		rows = append(rows, []string{
			v.Name, v.State, strings.Join(v.Partitions, ","), dash(v.GPUType),
			fmt.Sprintf("%d/%d", v.GPUsFree, v.GPUsTotal), v.Health, dash(v.Reason),
		})
	}
	writeTable(e.out, []string{"NODE", "STATE", "PARTITION", "GPU", "FREE/TOTAL", "HEALTH", "REASON"}, rows)
	return nil
}

// --- jobs ------------------------------------------------------------------

type jobView struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	User      string `json:"user"`
	State     string `json:"state"`
	Reason    string `json:"reason,omitempty"`
	GPUs      int    `json:"gpus"`
	Nodes     string `json:"nodes,omitempty"`
	Partition string `json:"partition"`
}

func cmdJobs(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "jobs")
	format := fs.String("o", "table", "output format: table|json")
	user := fs.String("user", "", "only jobs of this user")
	state := fs.String("state", "", "only jobs in this state (e.g. RUNNING, PENDING)")
	if _, err := parseInterspersed(fs, args); err != nil {
		return err
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	jobs, err := e.client.Jobs(ctx)
	if err != nil {
		return err
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].ID < jobs[j].ID })

	var views []jobView
	for _, j := range jobs {
		if *user != "" && j.User != *user {
			continue
		}
		if *state != "" && !strings.EqualFold(j.State, *state) {
			continue
		}
		views = append(views, jobView{j.ID, j.Name, j.User, j.State, j.Reason, j.GPUs, j.Nodes, j.Partition})
	}
	if *format == "json" {
		if views == nil {
			views = []jobView{}
		}
		return writeJSON(e.out, views)
	}
	rows := make([][]string, 0, len(views))
	for _, v := range views {
		rows = append(rows, []string{
			strconv.FormatInt(v.ID, 10), v.Name, v.User, v.State, dash(v.Reason),
			strconv.Itoa(v.GPUs), dash(v.Nodes), v.Partition,
		})
	}
	writeTable(e.out, []string{"JOBID", "NAME", "USER", "STATE", "REASON", "GPUS", "NODES", "PARTITION"}, rows)
	return nil
}

// --- fit -------------------------------------------------------------------

type fitView struct {
	Fits        bool           `json:"fits"`
	Placement   []planner.Slot `json:"placement,omitempty"`
	Reason      string         `json:"reason,omitempty"`
	FreeGPUs    int            `json:"free_gpus"`
	UsableNodes int            `json:"usable_nodes"`
}

func cmdFit(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "fit")
	gpus := fs.Int("gpus", 0, "total GPUs needed (required)")
	nodes := fs.Int("nodes", 0, "number of nodes (0 = let gpuq decide)")
	partition := fs.String("partition", "", "restrict to a partition")
	gpuType := fs.String("gpu-type", "", "restrict to a GPU type, e.g. h100")
	format := fs.String("o", "table", "output format: table|json")
	if _, err := parseInterspersed(fs, args); err != nil {
		return err
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	if *gpus <= 0 {
		return usageErr("--gpus must be greater than 0")
	}
	res, err := fitNow(ctx, e, planner.Request{GPUs: *gpus, Nodes: *nodes, Partition: *partition, GPUType: *gpuType})
	if err != nil {
		return err
	}
	if *format == "json" {
		if err := writeJSON(e.out, fitView{res.Fits, res.Placement, res.Reason, res.FreeGPUs, res.UsableNodes}); err != nil {
			return err
		}
	} else if res.Fits {
		fmt.Fprintln(e.out, "fits now:")
		for _, s := range res.Placement {
			fmt.Fprintf(e.out, "  %s  %d GPUs\n", s.Node, s.GPUs)
		}
	} else {
		fmt.Fprintf(e.out, "does not fit now: %s\n", res.Reason)
	}
	if !res.Fits {
		return &exitError{code: ExitNoFit}
	}
	return nil
}

func fitNow(ctx context.Context, e *env, req planner.Request) (planner.Result, error) {
	nodes, err := e.client.Nodes(ctx)
	if err != nil {
		return planner.Result{}, err
	}
	return planner.Fit(nodes, e.unhealthy(ctx), req), nil
}

// --- submit ----------------------------------------------------------------

func cmdSubmit(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "submit")
	file := fs.String("f", "", "job spec YAML file, or - for stdin (required)")
	dry := fs.Bool("dry-run", false, "validate and show the placement without submitting")
	if _, err := parseInterspersed(fs, args); err != nil {
		return err
	}
	if *file == "" {
		return usageErr("-f <job.yaml> is required")
	}

	var r = e.in
	defaultName := "job"
	if *file != "-" {
		f, err := openFile(*file)
		if err != nil {
			return err
		}
		defer f.Close()
		r = f
		defaultName = strings.TrimSuffix(filepath.Base(*file), filepath.Ext(*file))
	}
	js, err := spec.Parse(r, defaultName)
	if err != nil {
		return err
	}
	req, err := js.ToRequest()
	if err != nil {
		return err
	}

	// Pre-flight: advisory only, never blocks submission.
	verdict := "no GPUs requested"
	if req.GPUs > 0 {
		res, ferr := fitNow(ctx, e, planner.Request{GPUs: req.GPUs, Nodes: req.Nodes, Partition: req.Partition, GPUType: req.GPUType})
		switch {
		case ferr != nil:
			verdict = "placement check unavailable: " + ferr.Error()
		case res.Fits:
			names := make([]string, 0, len(res.Placement))
			for _, s := range res.Placement {
				names = append(names, fmt.Sprintf("%s(%d)", s.Node, s.GPUs))
			}
			verdict = "can start now on " + strings.Join(names, ", ")
		default:
			verdict = "will queue: " + res.Reason
		}
	}
	if *dry {
		fmt.Fprintf(e.out, "job %q: %d GPUs, %d node(s), time limit %s\n%s\n", req.Name, req.GPUs, max(req.Nodes, 1), req.TimeLimit, verdict)
		return nil
	}
	id, err := e.client.Submit(ctx, req)
	if err != nil {
		return err
	}
	fmt.Fprintf(e.out, "submitted job %d (%s)\n", id, verdict)
	return nil
}

// --- watch -----------------------------------------------------------------

func cmdWatch(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "watch")
	interval := fs.Duration("interval", 2*time.Second, "polling interval")
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageErr("usage: gpuq watch [--interval 2s] <jobid>")
	}
	id, err := strconv.ParseInt(pos[0], 10, 64)
	if err != nil {
		return usageErr("invalid job id %q", pos[0])
	}
	if *interval <= 0 {
		return usageErr("--interval must be positive")
	}

	var last string
	for {
		j, err := e.client.Job(ctx, id)
		if err != nil {
			if ctx.Err() != nil {
				return &exitError{code: 130, msg: "interrupted"}
			}
			return err
		}
		line := j.State
		if j.Reason != "" {
			line += " (" + j.Reason + ")"
		}
		if j.Nodes != "" {
			line += " on " + j.Nodes
		}
		if line != last {
			fmt.Fprintf(e.out, "%s  job %d  %s\n", time.Now().Format("15:04:05"), id, line)
			last = line
		}
		if j.Terminal() {
			if strings.EqualFold(j.State, "COMPLETED") {
				return nil
			}
			return &exitError{code: ExitJobFail, msg: fmt.Sprintf("job %d ended %s", id, j.State)}
		}
		select {
		case <-ctx.Done():
			return &exitError{code: 130, msg: "interrupted"}
		case <-time.After(*interval):
		}
	}
}

// --- cancel / drain / resume -----------------------------------------------

func cmdCancel(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "cancel")
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return usageErr("usage: gpuq cancel <jobid>...")
	}
	var errs []error
	for _, p := range pos {
		id, perr := strconv.ParseInt(p, 10, 64)
		if perr != nil {
			errs = append(errs, fmt.Errorf("invalid job id %q", p))
			continue
		}
		if cerr := e.client.Cancel(ctx, id); cerr != nil {
			errs = append(errs, fmt.Errorf("cancel %d: %w", id, cerr))
			continue
		}
		fmt.Fprintf(e.out, "cancelled job %d\n", id)
	}
	return errors.Join(errs...)
}

func cmdDrain(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "drain")
	reason := fs.String("reason", "", "why the node is being drained (required)")
	force := fs.Bool("force", false, "drain even if jobs are running on the node")
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(*reason) == "" {
		return usageErr("usage: gpuq drain <node> --reason \"...\" [--force]")
	}
	node := pos[0]

	if !*force {
		jobs, err := e.client.Jobs(ctx)
		if err != nil {
			return err
		}
		var running []string
		for _, j := range jobs {
			if !strings.EqualFold(j.State, "RUNNING") {
				continue
			}
			hosts, herr := slurm.ExpandHostlist(j.Nodes)
			if herr != nil {
				return fmt.Errorf("job %d has unparseable node list %q: %w", j.ID, j.Nodes, herr)
			}
			for _, h := range hosts {
				if h == node {
					running = append(running, strconv.FormatInt(j.ID, 10))
					break
				}
			}
		}
		if len(running) > 0 {
			return &exitError{code: ExitError, msg: fmt.Sprintf("refusing to drain %s: jobs running on it: %s (use --force to drain anyway)", node, strings.Join(running, ", "))}
		}
	}
	if err := e.client.SetNodeState(ctx, node, slurm.ActionDrain, *reason); err != nil {
		return err
	}
	fmt.Fprintf(e.out, "draining %s: %s\n", node, *reason)
	return nil
}

func cmdResume(ctx context.Context, e *env, args []string) error {
	fs := newFlagSet(e, "resume")
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return usageErr("usage: gpuq resume <node>")
	}
	if err := e.client.SetNodeState(ctx, pos[0], slurm.ActionResume, ""); err != nil {
		return err
	}
	fmt.Fprintf(e.out, "resumed %s\n", pos[0])
	return nil
}

// --- version ---------------------------------------------------------------

func cmdVersion(_ context.Context, e *env, _ []string) error {
	fmt.Fprintf(e.out, "gpuq %s (commit %s, built %s)\n", version.Version, version.Commit, version.Date)
	return nil
}
