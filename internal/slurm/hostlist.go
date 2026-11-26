package slurm

import (
	"fmt"
	"strconv"
	"strings"
)

const maxHostlist = 100000

// ExpandHostlist expands a Slurm hostlist expression such as
// "gpu-[01-03,07],login1" into individual host names.
func ExpandHostlist(s string) ([]string, error) {
	var out []string
	for _, tok := range splitTop(s) {
		if tok == "" {
			continue
		}
		hosts, err := expandOne(tok)
		if err != nil {
			return nil, err
		}
		out = append(out, hosts...)
		if len(out) > maxHostlist {
			return nil, fmt.Errorf("hostlist %q expands to too many hosts", s)
		}
	}
	return out, nil
}

// splitTop splits on commas that are not inside brackets.
func splitTop(s string) []string {
	var parts []string
	depth, start := 0, 0
	for i, r := range s {
		switch r {
		case '[':
			depth++
		case ']':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, s[start:])
}

func expandOne(tok string) ([]string, error) {
	i := strings.IndexByte(tok, '[')
	if i < 0 {
		return []string{tok}, nil
	}
	j := strings.IndexByte(tok[i:], ']')
	if j < 0 {
		return nil, fmt.Errorf("unbalanced bracket in %q", tok)
	}
	j += i
	prefix, body, rest := tok[:i], tok[i+1:j], tok[j+1:]

	restExp, err := expandOne(rest)
	if err != nil {
		return nil, err
	}

	var nums []string
	for _, part := range strings.Split(body, ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		if !isRange {
			nums = append(nums, part)
			continue
		}
		a, errA := strconv.Atoi(lo)
		b, errB := strconv.Atoi(hi)
		if errA != nil || errB != nil || a > b {
			return nil, fmt.Errorf("bad range %q in %q", part, tok)
		}
		if b-a > maxHostlist {
			return nil, fmt.Errorf("range %q too large", part)
		}
		width := 0
		if len(lo) > 1 && lo[0] == '0' {
			width = len(lo)
		}
		for n := a; n <= b; n++ {
			nums = append(nums, fmt.Sprintf("%0*d", width, n))
		}
	}

	out := make([]string, 0, len(nums)*len(restExp))
	for _, n := range nums {
		for _, r := range restExp {
			out = append(out, prefix+n+r)
		}
	}
	return out, nil
}
