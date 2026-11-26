// Package cli implements the gpuq command line.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/Rajrahane/gpuq/internal/health"
	"github.com/Rajrahane/gpuq/internal/slurm"
	"github.com/Rajrahane/gpuq/internal/slurm/fake"
	"github.com/Rajrahane/gpuq/internal/slurm/restd"
)

// Exit codes. Scripts can rely on these.
const (
	ExitOK      = 0
	ExitError   = 1
	ExitUsage   = 2
	ExitNoFit   = 3 // gpuq fit: request cannot start now
	ExitJobFail = 4 // gpuq watch: job ended in a non-COMPLETED state
)

// exitError carries a specific exit code up to Run.
type exitError struct {
	code int
	msg  string
}

func (e *exitError) Error() string { return e.msg }

type command struct {
	name    string
	summary string
	run     func(ctx context.Context, e *env, args []string) error
}

// env is everything a command needs; built once per invocation.
type env struct {
	in       io.Reader
	out, err io.Writer
	client   slurm.Client
	health   health.Source // may be nil
}

var commands []command

func init() {
	commands = []command{
		{"nodes", "list nodes with GPU capacity and health", cmdNodes},
		{"jobs", "list jobs", cmdJobs},
		{"fit", "check whether a GPU request can start now, and where", cmdFit},
		{"submit", "submit a job from a YAML spec", cmdSubmit},
		{"watch", "follow a job until it finishes", cmdWatch},
		{"cancel", "cancel jobs", cmdCancel},
		{"drain", "drain a node (refuses if jobs are running unless --force)", cmdDrain},
		{"resume", "return a drained node to service", cmdResume},
		{"version", "print version information", cmdVersion},
	}
}

type globals struct {
	server, user, tokenFile, promURL, promLabel string
	fake                                        bool
	timeout                                     time.Duration
}

// Run executes gpuq and returns the process exit code.
func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	g := globals{}
	fs := flag.NewFlagSet("gpuq", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&g.server, "server", def(getenv("GPUQ_SERVER"), "http://localhost:6820"), "slurmrestd base URL [GPUQ_SERVER]")
	fs.StringVar(&g.user, "user", def(getenv("GPUQ_USER"), getenv("USER")), "Slurm user the token belongs to [GPUQ_USER]")
	fs.StringVar(&g.tokenFile, "token-file", getenv("GPUQ_TOKEN_FILE"), "file containing a Slurm JWT [GPUQ_TOKEN_FILE] (or set GPUQ_TOKEN)")
	fs.StringVar(&g.promURL, "prometheus-url", getenv("GPUQ_PROMETHEUS_URL"), "Prometheus URL for DCGM health data [GPUQ_PROMETHEUS_URL]")
	fs.StringVar(&g.promLabel, "prometheus-node-label", def(getenv("GPUQ_PROM_NODE_LABEL"), "Hostname"), "metric label holding the Slurm node name")
	fs.BoolVar(&g.fake, "fake", getenv("GPUQ_FAKE") == "1", "use a built-in demo cluster instead of slurmrestd [GPUQ_FAKE=1]")
	fs.DurationVar(&g.timeout, "timeout", 30*time.Second, "per-request timeout")
	fs.Usage = func() { usage(stderr, fs) }

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return ExitOK
		}
		return ExitUsage
	}
	rest := fs.Args()
	if len(rest) == 0 {
		usage(stderr, fs)
		return ExitUsage
	}
	if rest[0] == "help" {
		usage(stdout, fs)
		return ExitOK
	}
	cmd := findCommand(rest[0])
	if cmd == nil {
		fmt.Fprintf(stderr, "gpuq: unknown command %q\n\n", rest[0])
		usage(stderr, fs)
		return ExitUsage
	}

	e := &env{in: stdin, out: stdout, err: stderr}
	if cmd.name != "version" {
		if err := buildBackend(e, g, getenv); err != nil {
			fmt.Fprintf(stderr, "gpuq: %v\n", err)
			return ExitUsage
		}
	}
	if err := cmd.run(ctx, e, rest[1:]); err != nil {
		var ee *exitError
		switch {
		case errors.Is(err, flag.ErrHelp):
			return ExitOK
		case errors.As(err, &ee):
			if ee.msg != "" {
				fmt.Fprintf(stderr, "gpuq: %s\n", ee.msg)
			}
			return ee.code
		default:
			fmt.Fprintf(stderr, "gpuq: %v\n", err)
			return ExitError
		}
	}
	return ExitOK
}

func buildBackend(e *env, g globals, getenv func(string) string) error {
	if g.fake {
		e.client = fake.NewDemo()
		e.health = health.Static(fake.DemoUnhealthy())
		return nil
	}
	var ts restd.TokenSource
	switch {
	case getenv("GPUQ_TOKEN") != "":
		ts = restd.StaticToken(getenv("GPUQ_TOKEN"))
	case g.tokenFile != "":
		ts = restd.FileToken{Path: g.tokenFile}
	default:
		return errors.New("no Slurm token: set GPUQ_TOKEN or GPUQ_TOKEN_FILE (mint one with `scontrol token`), or try --fake")
	}
	c, err := restd.New(restd.Config{
		BaseURL: g.server, User: g.user, Token: ts,
		APIVersion: getenv("GPUQ_API_VERSION"),
		HTTPClient: httpClient(g.timeout),
	})
	if err != nil {
		return err
	}
	e.client = c
	if g.promURL != "" {
		e.health = &health.Prometheus{BaseURL: g.promURL, NodeLabel: g.promLabel}
	}
	return nil
}

func findCommand(name string) *command {
	for i := range commands {
		if commands[i].name == name {
			return &commands[i]
		}
	}
	return nil
}

func usage(w io.Writer, fs *flag.FlagSet) {
	fmt.Fprintln(w, "gpuq - GPU-aware job placement and node health for Slurm clusters")
	fmt.Fprintln(w, "\nUsage:\n  gpuq [global flags] <command> [flags] [args]\n\nCommands:")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-8s %s\n", c.name, c.summary)
	}
	fmt.Fprintln(w, "\nGlobal flags:")
	fs.SetOutput(w)
	fs.PrintDefaults()
	fmt.Fprintln(w, "\nExit codes: 0 ok, 1 error, 2 usage, 3 request does not fit now (fit), 4 job did not complete (watch)")
}

func def(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

// parseInterspersed lets flags appear before or after positional arguments.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, &exitError{code: ExitUsage} // flag already printed the problem
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return pos, nil
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
}

func newFlagSet(e *env, name string) *flag.FlagSet {
	fs := flag.NewFlagSet("gpuq "+name, flag.ContinueOnError)
	fs.SetOutput(e.err)
	return fs
}

func usageErr(format string, a ...any) error {
	return &exitError{code: ExitUsage, msg: fmt.Sprintf(format, a...)}
}

// unhealthy fetches the health map; failures degrade to a warning.
func (e *env) unhealthy(ctx context.Context) map[string]string {
	if e.health == nil {
		return nil
	}
	m, err := e.health.Unhealthy(ctx)
	if err != nil {
		fmt.Fprintf(e.err, "gpuq: warning: health data unavailable: %v\n", err)
		return nil
	}
	return m
}

func httpClient(timeout time.Duration) *http.Client { return &http.Client{Timeout: timeout} }

func openFile(path string) (*os.File, error) { return os.Open(path) }
