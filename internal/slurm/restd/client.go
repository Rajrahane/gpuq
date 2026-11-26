// Package restd implements slurm.Client against the slurmrestd HTTP API.
//
// NOTE: response shapes target the v0.0.44 data plugin. They are covered by
// fixture tests but have NOT yet been verified against a live slurmrestd;
// capture real responses into testdata/ before trusting this in production.
package restd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

const (
	defaultAPIVersion = "v0.0.44"
	maxBody           = 32 << 20
)

// TokenSource supplies a JWT for each request, so rotation is picked up.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// StaticToken is a fixed JWT.
type StaticToken string

// Token implements TokenSource.
func (t StaticToken) Token(context.Context) (string, error) {
	if t == "" {
		return "", errors.New("empty token")
	}
	return string(t), nil
}

// FileToken re-reads a token file on every request (supports rotation).
type FileToken struct{ Path string }

// Token implements TokenSource.
func (f FileToken) Token(context.Context) (string, error) {
	b, err := os.ReadFile(f.Path)
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("token file %s is empty", f.Path)
	}
	return t, nil
}

// Config configures a Client.
type Config struct {
	BaseURL    string // e.g. http://localhost:6820
	User       string // Slurm user the JWT was minted for
	Token      TokenSource
	APIVersion string       // default v0.0.44
	HTTPClient *http.Client // default: 30s timeout
	MaxRetries int          // extra attempts for idempotent GETs (default 2)
}

// Client talks to slurmrestd.
type Client struct {
	base    string
	version string
	user    string
	token   TokenSource
	hc      *http.Client
	retries int
}

var _ slurm.Client = (*Client)(nil)

// New validates cfg and returns a Client.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid slurmrestd URL %q", cfg.BaseURL)
	}
	if cfg.Token == nil {
		return nil, errors.New("a token source is required")
	}
	if cfg.User == "" {
		return nil, errors.New("a Slurm user name is required")
	}
	c := &Client{
		base:    strings.TrimRight(cfg.BaseURL, "/"),
		version: cfg.APIVersion,
		user:    cfg.User,
		token:   cfg.Token,
		hc:      cfg.HTTPClient,
		retries: cfg.MaxRetries,
	}
	if c.version == "" {
		c.version = defaultAPIVersion
	}
	if c.hc == nil {
		c.hc = &http.Client{Timeout: 30 * time.Second}
	}
	if c.retries == 0 {
		c.retries = 2
	}
	return c, nil
}

// APIError is a non-2xx response from slurmrestd.
type APIError struct {
	Status   int
	Messages []string
}

func (e *APIError) Error() string {
	if len(e.Messages) == 0 {
		return fmt.Sprintf("slurmrestd: HTTP %d", e.Status)
	}
	return fmt.Sprintf("slurmrestd: HTTP %d: %s", e.Status, strings.Join(e.Messages, "; "))
}

type apiErrors struct {
	Errors []struct {
		Error       string `json:"error"`
		Description string `json:"description"`
	} `json:"errors"`
}

func (a apiErrors) messages() []string {
	var out []string
	for _, e := range a.Errors {
		switch {
		case e.Error != "" && e.Description != "":
			out = append(out, e.Description+": "+e.Error)
		case e.Error != "":
			out = append(out, e.Error)
		case e.Description != "":
			out = append(out, e.Description)
		}
	}
	return out
}

func retryable(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.Status >= 500 || ae.Status == http.StatusTooManyRequests
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne)
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
	}
	attempts := 1
	if method == http.MethodGet {
		attempts += c.retries
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(i) * 200 * time.Millisecond):
			}
		}
		lastErr = c.once(ctx, method, path, body, out)
		if lastErr == nil || !retryable(lastErr) {
			return lastErr
		}
	}
	return lastErr
}

func (c *Client) once(ctx context.Context, method, path string, body []byte, out any) error {
	tok, err := c.token.Token(ctx)
	if err != nil {
		return err
	}
	endpoint := c.base + "/slurm/" + c.version + path
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-SLURM-USER-NAME", c.user)
	req.Header.Set("X-SLURM-USER-TOKEN", tok)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		ae := &APIError{Status: resp.StatusCode}
		var es apiErrors
		if json.Unmarshal(data, &es) == nil {
			ae.Messages = es.messages()
		}
		return ae
	}
	if out == nil || len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// Nodes implements slurm.Client.
func (c *Client) Nodes(ctx context.Context) ([]slurm.Node, error) {
	var resp struct {
		Nodes []nodeJSON `json:"nodes"`
	}
	if err := c.do(ctx, http.MethodGet, "/nodes", nil, &resp); err != nil {
		return nil, err
	}
	out := make([]slurm.Node, 0, len(resp.Nodes))
	for _, n := range resp.Nodes {
		out = append(out, n.toNode())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Jobs implements slurm.Client.
func (c *Client) Jobs(ctx context.Context) ([]slurm.Job, error) {
	var resp struct {
		Jobs []jobJSON `json:"jobs"`
	}
	if err := c.do(ctx, http.MethodGet, "/jobs", nil, &resp); err != nil {
		return nil, err
	}
	out := make([]slurm.Job, 0, len(resp.Jobs))
	for _, j := range resp.Jobs {
		out = append(out, j.toJob())
	}
	return out, nil
}

// Job implements slurm.Client.
func (c *Client) Job(ctx context.Context, id int64) (slurm.Job, error) {
	var resp struct {
		Jobs []jobJSON `json:"jobs"`
	}
	err := c.do(ctx, http.MethodGet, "/job/"+strconv.FormatInt(id, 10), nil, &resp)
	var ae *APIError
	switch {
	case errors.As(err, &ae) && (ae.Status == http.StatusNotFound || strings.Contains(strings.Join(ae.Messages, " "), "Invalid job id")):
		return slurm.Job{}, fmt.Errorf("job %d: %w", id, slurm.ErrNotFound)
	case err != nil:
		return slurm.Job{}, err
	case len(resp.Jobs) == 0:
		return slurm.Job{}, fmt.Errorf("job %d: %w", id, slurm.ErrNotFound)
	}
	return resp.Jobs[0].toJob(), nil
}

// Submit implements slurm.Client.
func (c *Client) Submit(ctx context.Context, req slurm.SubmitRequest) (int64, error) {
	var resp struct {
		JobID int64 `json:"job_id"`
		apiErrors
	}
	if err := c.do(ctx, http.MethodPost, "/job/submit", buildSubmitBody(req), &resp); err != nil {
		return 0, err
	}
	if msgs := resp.messages(); len(msgs) > 0 {
		return 0, &APIError{Status: http.StatusOK, Messages: msgs}
	}
	if resp.JobID == 0 {
		return 0, errors.New("slurmrestd returned no job id")
	}
	return resp.JobID, nil
}

// Cancel implements slurm.Client.
func (c *Client) Cancel(ctx context.Context, id int64) error {
	return c.do(ctx, http.MethodDelete, "/job/"+strconv.FormatInt(id, 10), nil, nil)
}

// SetNodeState implements slurm.Client.
func (c *Client) SetNodeState(ctx context.Context, name string, action slurm.NodeAction, reason string) error {
	body := map[string]any{"state": []string{string(action)}}
	if action == slurm.ActionDrain {
		body["reason"] = reason
	}
	return c.do(ctx, http.MethodPost, "/node/"+url.PathEscape(name), body, nil)
}

const defaultPath = "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

func buildSubmitBody(req slurm.SubmitRequest) map[string]any {
	env := []string{defaultPath}
	keys := make([]string, 0, len(req.Env))
	for k := range req.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = append(env, k+"="+req.Env[k])
	}

	job := map[string]any{
		"name":        req.Name,
		"script":      req.Script,
		"environment": env,
	}
	if req.Partition != "" {
		job["partition"] = req.Partition
	}
	if req.WorkDir != "" {
		job["current_working_directory"] = req.WorkDir
	}
	if req.CPUsPerTask > 0 {
		job["cpus_per_task"] = req.CPUsPerTask
	}
	if req.TimeLimit > 0 {
		mins := int64((req.TimeLimit + time.Minute - 1) / time.Minute)
		job["time_limit"] = map[string]any{"set": true, "number": mins}
	}
	nodes := req.Nodes
	if nodes > 0 {
		job["nodes"] = strconv.Itoa(nodes)
	} else {
		nodes = 1
	}
	if req.GPUs > 0 {
		per := req.GPUs / nodes
		spec := "gres/gpu"
		if req.GPUType != "" {
			spec += ":" + req.GPUType
		}
		job["tres_per_node"] = spec + ":" + strconv.Itoa(per)
	}
	return map[string]any{"job": job}
}

// --- JSON shapes -----------------------------------------------------------

// noVal decodes Slurm's "number or {set,infinite,number}" fields.
type noVal struct {
	Set      bool
	Infinite bool
	Number   int64
}

func (n *noVal) UnmarshalJSON(b []byte) error {
	s := bytes.TrimSpace(b)
	if len(s) == 0 || string(s) == "null" {
		return nil
	}
	if s[0] == '{' {
		var o struct {
			Set      bool    `json:"set"`
			Infinite bool    `json:"infinite"`
			Number   float64 `json:"number"`
		}
		if err := json.Unmarshal(s, &o); err != nil {
			return err
		}
		*n = noVal{Set: o.Set, Infinite: o.Infinite, Number: int64(o.Number)}
		return nil
	}
	var f float64
	if err := json.Unmarshal(s, &f); err != nil {
		return err
	}
	*n = noVal{Set: true, Number: int64(f)}
	return nil
}

// strList decodes a string or an array of strings.
type strList []string

func (l *strList) UnmarshalJSON(b []byte) error {
	s := bytes.TrimSpace(b)
	if len(s) == 0 || string(s) == "null" {
		return nil
	}
	if s[0] == '"' {
		var one string
		if err := json.Unmarshal(s, &one); err != nil {
			return err
		}
		*l = strList{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(s, &many); err != nil {
		return err
	}
	*l = many
	return nil
}

type nodeJSON struct {
	Name       string   `json:"name"`
	State      strList  `json:"state"`
	Partitions []string `json:"partitions"`
	CPUs       noVal    `json:"cpus"`
	RealMemory noVal    `json:"real_memory"`
	Gres       string   `json:"gres"`
	GresUsed   string   `json:"gres_used"`
	Reason     string   `json:"reason"`
}

func (n nodeJSON) toNode() slurm.Node {
	total, typ := slurm.ParseGRES(n.Gres)
	used, _ := slurm.ParseGRES(n.GresUsed)
	return slurm.Node{
		Name:       n.Name,
		States:     []string(n.State),
		Partitions: n.Partitions,
		CPUs:       int(n.CPUs.Number),
		MemoryMB:   n.RealMemory.Number,
		GPUType:    typ,
		GPUsTotal:  total,
		GPUsUsed:   used,
		Reason:     n.Reason,
	}
}

type jobJSON struct {
	JobID       int64   `json:"job_id"`
	Name        string  `json:"name"`
	UserName    string  `json:"user_name"`
	Partition   string  `json:"partition"`
	JobState    strList `json:"job_state"`
	StateReason string  `json:"state_reason"`
	Nodes       string  `json:"nodes"`
	TresReqStr  string  `json:"tres_req_str"`
	TimeLimit   noVal   `json:"time_limit"`
	SubmitTime  noVal   `json:"submit_time"`
}

func (j jobJSON) toJob() slurm.Job {
	state := ""
	if len(j.JobState) > 0 {
		state = j.JobState[0]
	}
	reason := j.StateReason
	if strings.EqualFold(reason, "None") {
		reason = ""
	}
	job := slurm.Job{
		ID:        j.JobID,
		Name:      j.Name,
		User:      j.UserName,
		Partition: j.Partition,
		State:     state,
		Reason:    reason,
		Nodes:     j.Nodes,
		GPUs:      slurm.ParseTRESGPUs(j.TresReqStr),
	}
	if j.TimeLimit.Set && !j.TimeLimit.Infinite {
		job.TimeLimit = time.Duration(j.TimeLimit.Number) * time.Minute
	}
	if j.SubmitTime.Set && j.SubmitTime.Number > 0 {
		job.Submitted = time.Unix(j.SubmitTime.Number, 0).UTC()
	}
	return job
}
