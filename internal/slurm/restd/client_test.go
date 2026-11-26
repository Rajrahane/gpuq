package restd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

const nodesFixture = `{"nodes":[
 {"name":"gpu-02","state":["MIXED"],"partitions":["gpu"],"cpus":128,"real_memory":2048000,
  "gres":"gpu:h100:8(S:0-1)","gres_used":"gpu:h100:3(IDX:0-2)","reason":""},
 {"name":"gpu-01","state":["IDLE","DRAIN"],"partitions":["gpu"],"cpus":{"set":true,"infinite":false,"number":128},
  "real_memory":{"set":true,"infinite":false,"number":2048000},
  "gres":"gpu:h100:8","gres_used":"gpu:h100:0(IDX:N/A)","reason":"xid 79"}
]}`

const jobsFixture = `{"jobs":[
 {"job_id":1001,"name":"pretrain","user_name":"alice","partition":"gpu","job_state":["RUNNING"],
  "state_reason":"None","nodes":"gpu-[01-02]","tres_req_str":"cpu=64,mem=1T,node=2,gres/gpu=16,gres/gpu:h100=16",
  "time_limit":{"set":true,"infinite":false,"number":240},"submit_time":{"set":true,"infinite":false,"number":1700000000}},
 {"job_id":1002,"name":"eval","user_name":"bob","partition":"gpu","job_state":"PENDING",
  "state_reason":"Resources","nodes":"","tres_req_str":"cpu=8,gres/gpu=4","time_limit":{"set":false,"infinite":true,"number":0}}
]}`

func newTestClient(t *testing.T, h http.Handler) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL, User: "alice", Token: StaticToken("tok"), MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNodes(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/slurm/v0.0.44/nodes" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("X-SLURM-USER-NAME") != "alice" || r.Header.Get("X-SLURM-USER-TOKEN") != "tok" {
			t.Errorf("missing auth headers: %v", r.Header)
		}
		io.WriteString(w, nodesFixture)
	}))
	nodes, err := c.Nodes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0].Name != "gpu-01" {
		t.Fatalf("want 2 nodes sorted by name, got %+v", nodes)
	}
	n1, n2 := nodes[0], nodes[1]
	if !n1.Drained() || n1.Reason != "xid 79" || n1.GPUsTotal != 8 || n1.GPUsFree() != 8 || n1.GPUType != "h100" {
		t.Errorf("gpu-01 decoded wrong: %+v", n1)
	}
	if n2.GPUsUsed != 3 || n2.GPUsFree() != 5 || n2.CPUs != 128 || !n2.Schedulable() {
		t.Errorf("gpu-02 decoded wrong: %+v", n2)
	}
}

func TestJobs(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, jobsFixture)
	}))
	jobs, err := c.Jobs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 {
		t.Fatalf("got %d jobs", len(jobs))
	}
	j := jobs[0]
	if j.GPUs != 16 || j.State != "RUNNING" || j.Reason != "" || j.TimeLimit != 4*time.Hour || j.Submitted.IsZero() {
		t.Errorf("job 0 decoded wrong: %+v", j)
	}
	p := jobs[1]
	if p.State != "PENDING" || p.Reason != "Resources" || p.GPUs != 4 || p.TimeLimit != 0 {
		t.Errorf("job 1 decoded wrong: %+v", p)
	}
}

func TestRetriesOnServerError(t *testing.T) {
	var calls atomic.Int32
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, `{"nodes":[]}`)
	}))
	if _, err := c.Nodes(context.Background()); err != nil {
		t.Fatalf("expected success after retries: %v", err)
	}
	if calls.Load() != 3 {
		t.Errorf("calls = %d, want 3", calls.Load())
	}
}

func TestNoRetryOnPost(t *testing.T) {
	var calls atomic.Int32
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, `{"errors":[{"error":"boom"}]}`)
	}))
	_, err := c.Submit(context.Background(), slurm.SubmitRequest{Name: "x", Script: "#!/bin/bash\ntrue"})
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 500 || len(ae.Messages) != 1 {
		t.Fatalf("want APIError 500, got %v", err)
	}
	if calls.Load() != 1 {
		t.Errorf("POST was retried %d times", calls.Load())
	}
}

func TestSubmitBody(t *testing.T) {
	var got map[string]any
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/slurm/v0.0.44/job/submit" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&got)
		io.WriteString(w, `{"job_id":4242}`)
	}))
	id, err := c.Submit(context.Background(), slurm.SubmitRequest{
		Name: "train", Partition: "gpu", Script: "#!/bin/bash\nsrun train", GPUs: 16, GPUType: "h100",
		Nodes: 2, TimeLimit: 90*time.Minute + time.Second, Env: map[string]string{"A": "1"},
	})
	if err != nil || id != 4242 {
		t.Fatalf("id=%d err=%v", id, err)
	}
	job := got["job"].(map[string]any)
	if job["tres_per_node"] != "gres/gpu:h100:8" || job["nodes"] != "2" || job["partition"] != "gpu" {
		t.Errorf("bad body: %v", job)
	}
	if tl := job["time_limit"].(map[string]any); tl["number"].(float64) != 91 {
		t.Errorf("time limit should round up to 91 min: %v", tl)
	}
	if env := job["environment"].([]any); len(env) != 2 || env[1] != "A=1" {
		t.Errorf("env = %v", env)
	}
}

func TestSubmitSurfacesBodyErrors(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"job_id":0,"errors":[{"error":"Invalid account"}]}`)
	}))
	if _, err := c.Submit(context.Background(), slurm.SubmitRequest{Name: "x"}); err == nil {
		t.Fatal("expected error from errors[] in 200 response")
	}
}

func TestJobNotFound(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, `{"errors":[{"error":"Invalid job id specified"}]}`)
	}))
	c.retries = 0
	if _, err := c.Job(context.Background(), 9); !errors.Is(err, slurm.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestSetNodeState(t *testing.T) {
	var got map[string]any
	var path string
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		json.NewDecoder(r.Body).Decode(&got)
	}))
	if err := c.SetNodeState(context.Background(), "gpu-01", slurm.ActionDrain, "xid 79"); err != nil {
		t.Fatal(err)
	}
	if path != "/slurm/v0.0.44/node/gpu-01" || got["reason"] != "xid 79" || got["state"].([]any)[0] != "DRAIN" {
		t.Errorf("bad drain request: %s %v", path, got)
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(Config{BaseURL: "nope", User: "u", Token: StaticToken("t")}); err == nil {
		t.Error("expected invalid URL error")
	}
	if _, err := New(Config{BaseURL: "http://x:6820", User: "u"}); err == nil {
		t.Error("expected missing token error")
	}
}
