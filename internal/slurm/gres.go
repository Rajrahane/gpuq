package slurm

import (
	"strconv"
	"strings"
)

// ParseGRES extracts the GPU count and type from a Slurm GRES string such as
// "gpu:h100:8(S:0-1)", "gpu:8" or "gpu:h100:2(IDX:0-1),shard:4".
func ParseGRES(s string) (count int, gpuType string) {
	for _, ent := range strings.Split(s, ",") {
		ent = strings.TrimSpace(ent)
		if i := strings.Index(ent, "("); i >= 0 {
			ent = ent[:i]
		}
		ent = strings.TrimPrefix(ent, "gres/")
		parts := strings.Split(ent, ":")
		if parts[0] != "gpu" {
			continue
		}
		switch len(parts) {
		case 1:
			count++
		case 2:
			if n, err := strconv.Atoi(parts[1]); err == nil {
				count += n
			} else {
				gpuType = parts[1]
				count++
			}
		default:
			gpuType = parts[1]
			if n, err := strconv.Atoi(parts[2]); err == nil {
				count += n
			}
		}
	}
	return count, gpuType
}

// ParseTRESGPUs extracts the requested GPU count from a TRES string such as
// "cpu=8,mem=64G,node=1,gres/gpu=8,gres/gpu:h100=8". Slurm reports both a
// generic and a typed entry, so the generic one wins to avoid double counting.
func ParseTRESGPUs(s string) int {
	generic := -1
	typed := 0
	for _, ent := range strings.Split(s, ",") {
		key, val, ok := strings.Cut(strings.TrimSpace(ent), "=")
		if !ok {
			continue
		}
		n, err := strconv.Atoi(val)
		if err != nil {
			continue
		}
		switch {
		case key == "gres/gpu":
			generic = n
		case strings.HasPrefix(key, "gres/gpu:"):
			typed += n
		}
	}
	if generic >= 0 {
		return generic
	}
	return typed
}
