// Package health reports GPU nodes that look unhealthy according to telemetry,
// even when Slurm still considers them schedulable.
package health

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Source returns unhealthy nodes mapped to a short reason such as "xid:79".
type Source interface {
	Unhealthy(ctx context.Context) (map[string]string, error)
}

// Static is a fixed Source, used by the demo cluster and tests.
type Static map[string]string

// Unhealthy implements Source.
func (s Static) Unhealthy(context.Context) (map[string]string, error) {
	out := make(map[string]string, len(s))
	for k, v := range s {
		out[k] = v
	}
	return out, nil
}

// Prometheus queries a Prometheus server for DCGM Xid errors.
type Prometheus struct {
	BaseURL   string       // e.g. http://prometheus:9090
	NodeLabel string       // label holding the Slurm node name (default "Hostname")
	HTTP      *http.Client // default: 10s timeout
}

// Query returns the PromQL expression used for the given node label.
func Query(nodeLabel string) string {
	if nodeLabel == "" {
		nodeLabel = "Hostname"
	}
	return fmt.Sprintf("max by (%s) (DCGM_FI_DEV_XID_ERRORS > 0)", nodeLabel)
}

// Unhealthy implements Source.
func (p *Prometheus) Unhealthy(ctx context.Context) (map[string]string, error) {
	label := p.NodeLabel
	if label == "" {
		label = "Hostname"
	}
	hc := p.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	u := strings.TrimRight(p.BaseURL, "/") + "/api/v1/query?" + url.Values{"query": {Query(label)}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus: HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("prometheus status %q", parsed.Status)
	}
	out := make(map[string]string)
	for _, r := range parsed.Data.Result {
		node := r.Metric[label]
		if node == "" {
			continue
		}
		val, _ := r.Value[1].(string)
		out[node] = "xid:" + val
	}
	return out, nil
}
