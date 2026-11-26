// Package spec parses declarative job files into slurm.SubmitRequest.
package spec

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/Rajrahane/gpuq/internal/slurm"
)

// JobSpec is the YAML schema users write.
type JobSpec struct {
	Name        string            `yaml:"name"`
	Partition   string            `yaml:"partition"`
	GPUs        int               `yaml:"gpus"`
	GPUType     string            `yaml:"gpu_type"`
	Nodes       int               `yaml:"nodes"`
	CPUsPerTask int               `yaml:"cpus_per_task"`
	Time        string            `yaml:"time"`
	WorkDir     string            `yaml:"workdir"`
	Env         map[string]string `yaml:"env"`
	Command     string            `yaml:"command"`
}

// Parse decodes a job spec strictly (unknown fields are errors). defaultName
// is used when the file does not set one.
func Parse(r io.Reader, defaultName string) (*JobSpec, error) {
	data, err := io.ReadAll(io.LimitReader(r, 1<<20))
	if err != nil {
		return nil, err
	}
	var s JobSpec
	if err := yaml.UnmarshalWithOptions(data, &s, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("parse job spec: %w", err)
	}
	if s.Name == "" {
		s.Name = defaultName
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// Validate checks the spec for internal consistency.
func (s *JobSpec) Validate() error {
	var errs []error
	if strings.TrimSpace(s.Name) == "" {
		errs = append(errs, errors.New("name is required"))
	}
	if strings.TrimSpace(s.Command) == "" {
		errs = append(errs, errors.New("command is required"))
	}
	if s.GPUs < 0 {
		errs = append(errs, errors.New("gpus must not be negative"))
	}
	if s.Nodes < 0 {
		errs = append(errs, errors.New("nodes must not be negative"))
	}
	if s.Nodes > 1 && s.GPUs%s.Nodes != 0 {
		errs = append(errs, fmt.Errorf("gpus (%d) must divide evenly across nodes (%d)", s.GPUs, s.Nodes))
	}
	if s.Time == "" {
		errs = append(errs, errors.New("time is required (e.g. 4h, 90m, 1d2h)"))
	} else if _, err := ParseDuration(s.Time); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// ToRequest converts the spec into a submit request.
func (s *JobSpec) ToRequest() (slurm.SubmitRequest, error) {
	if err := s.Validate(); err != nil {
		return slurm.SubmitRequest{}, err
	}
	d, _ := ParseDuration(s.Time)
	script := s.Command
	if !strings.HasPrefix(script, "#!") {
		script = "#!/bin/bash\nset -euo pipefail\n" + script
	}
	if !strings.HasSuffix(script, "\n") {
		script += "\n"
	}
	return slurm.SubmitRequest{
		Name:        s.Name,
		Partition:   s.Partition,
		Script:      script,
		GPUs:        s.GPUs,
		GPUType:     s.GPUType,
		Nodes:       s.Nodes,
		CPUsPerTask: s.CPUsPerTask,
		TimeLimit:   d,
		WorkDir:     s.WorkDir,
		Env:         s.Env,
	}, nil
}

var dayRe = regexp.MustCompile(`^(\d+)d(.*)$`)

// ParseDuration is time.ParseDuration plus a leading day component ("1d2h").
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	var total time.Duration
	if m := dayRe.FindStringSubmatch(s); m != nil {
		days, err := strconv.Atoi(m[1])
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		total += time.Duration(days) * 24 * time.Hour
		s = m[2]
	}
	if s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q (use forms like 4h, 90m, 1d2h)", s)
		}
		total += d
	}
	if total <= 0 {
		return 0, fmt.Errorf("duration must be positive")
	}
	return total, nil
}
