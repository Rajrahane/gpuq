# gpuq roadmap: from prototype to production-grade

## 0. Make it real (do first)
- [ ] Stand up Slurm + slurmrestd locally (Slinky on `kind`, or docker Slurm with fake GRES). Capture real JSON for nodes, jobs, submit, drain into `testdata/` golden files.
- [ ] Fix client decoding against reality; add a contract test per supported API version (v0.0.42-v0.0.44).
- [ ] Add an integration test target (`make itest`) that runs the CLI against that cluster in CI.
- [ ] Decide: keep the hand-rolled client, or add an adapter over `SlinkyProject/slurm-client` (typed, multi-version, informer cache). The `slurm.Client` interface already allows either.

## 1. Scheduling intelligence (the differentiating part)
- [ ] **Start-time estimate**: combine running jobs' start + time limit with pending queue to answer "when would this start?".
- [ ] **Topology-aware placement**: prefer nodes in the same rack / InfiniBand island / NVLink domain; read Slurm `topology.conf` or node features.
- [ ] **Reservations and partitions**: respect reservations, QoS, account limits, GRES types.
- [ ] **Fragmentation report**: `gpuq frag` shows stranded GPUs and which small jobs block whole-node placements.
- [ ] **Explain pending**: map Slurm reason codes (Resources, Priority, AssocGrpGRES, ReqNodeNotAvail) to plain-language next steps.
- [ ] **What-if**: `gpuq fit --drain gpu-03` shows capacity impact before maintenance.

## 2. GPU health
- [ ] Multiple signals: Xid codes (classify fatal vs. benign), ECC errors, thermal throttling, NVLink/IB error counters, DCGM diagnostics results.
- [ ] Health policy file (YAML): which signals make a node "suspect" vs. "unhealthy".
- [ ] `gpuq health --suggest-drain` proposes drains with evidence; never drains without confirmation.
- [ ] Optional: read Soperator ActiveCheck / Kubernetes node conditions where available.

## 3. CLI quality
- [ ] Migrate to `cobra` for shell completion (bash/zsh/fish), man pages and consistent help.
- [ ] Config file + named contexts (`~/.config/gpuq/config.yaml`, `gpuq --context prod`).
- [ ] Stable `-o json` schemas (versioned, documented); `-o yaml`; `--no-color`; a `--watch` mode for `nodes`.
- [ ] Interactive TUI (`gpuq top`) built on Bubble Tea.
- [ ] Token UX: `gpuq auth login` to mint/refresh via `scontrol token` over SSH or read a Kubernetes Secret; never accept tokens as flags (shell history).

## 4. Reliability and security
- [ ] TLS/mTLS support, custom CA, `--insecure` gated behind an explicit warning.
- [ ] Retries with jitter and a circuit breaker; honor `Retry-After`; per-command deadlines.
- [ ] Idempotent submit (client token / job name + comment dedupe) so a retried POST cannot double-submit.
- [ ] Redact tokens in logs/errors; run `govulncheck` and `gosec` in CI.
- [ ] Least-privilege guidance: read-only token mode vs. admin ops (drain/resume) requiring explicit confirmation.

## 5. Observability
- [ ] `log/slog` structured logging with `--log-level`, `--log-format json`.
- [ ] `gpuq daemon`: long-running mode exposing Prometheus metrics (free GPUs per partition, fragmentation ratio, pending-by-reason, unhealthy nodes). Fills the gap left by the archived slurm-exporter.
- [ ] OpenTelemetry traces around slurmrestd calls.

## 6. Performance
- [ ] Informer-style cache (list + periodic resync or slurmrestd polling with ETag-like diffing) for daemon mode.
- [ ] Benchmarks with 5k-node synthetic clusters; planner stays sub-millisecond per request.
- [ ] Concurrent fetch of nodes/jobs/health with `errgroup`.

## 7. Packaging and release
- [ ] GoReleaser: linux/darwin/windows, arm64/amd64, checksums, SBOM (syft), cosign signatures, Homebrew tap.
- [ ] Distroless container image (Dockerfile included) and a `kubectl`-style plugin wrapper.
- [ ] Semantic versioning, CHANGELOG, `gpuq version --check`.

## 8. Testing depth
- [ ] Fuzz: job spec parser, hostlist expander, GRES/TRES parsers.
- [ ] Property tests for the planner (never over-allocates, never uses unhealthy/drained nodes, best-fit monotonicity).
- [ ] Chaos tests: slurmrestd timeouts, partial JSON, 5xx storms.

## 9. Community and upstream
- [ ] Contribute missing endpoints (partitions, reservations) to `SlinkyProject/slurm-client`.
- [ ] Document tested versions: Slurm 24.05+, Soperator, Slinky operator.
- [ ] Write an architecture doc and a short "how placement works" explainer.
