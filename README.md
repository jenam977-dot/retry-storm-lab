# Retry Storm Lab

**Your retries can DDoS your own database — and the outage can outlive the bug that started it. Simulate it first.**

Retry Storm Lab is a deterministic, offline, zero-dependency CLI that replays a
fault through your whole call chain — mobile app → gateway → service →
dependency client — with every layer's real retry policy, and answers:

- How much does one user request **amplify** when the dependency is failing?
  (3 attempts at each of 4 layers = **81 backend calls** per click.)
- Does the system **recover** when the fault ends, or is it a **metastable
  failure** — kept down by its own retries, where fixing the original bug
  changes nothing?
- How much dependency work is **wasted** on callers who already timed out?
- Which fix actually works for *your* numbers: one retry layer, full jitter,
  a retry budget, a circuit breaker — simulated side by side, same traffic,
  same fault, same seed.

```bash
pip install retry-storm-lab
# PyPI release prepared; until it lands: pip install git+https://github.com/jenam977-dot/retry-storm-lab.git
retry-storm simulate examples/bad.json
```

```
Retry Storm Lab -- checkout chain, every layer retries
Verdict: BLOCK   Score: 0/100 (F)   Seed: 42

Worst-case amplification: 27x per user request
Expected amplification: 2.0x at 50% leaf failure, 9.42x at 90%, 27.0x at 100%

Simulated 3445 user requests at 100 rps; fault 10s-15s against ledger-db (capacity 150 rps)
  success rate        27.6%
  amplification       19.82x (68289 dependency jobs)
  peak load           2858 rps
  peak queue          63272 waiting
  wasted work         11.7% (8023 jobs finished after caller gave up)
  recovery            NEVER (metastable)

What-if fixes (same traffic, same fault, same seed):
  variant                             success  amplif.  peak rps           recovery
  current config                        27.6%   19.82x      2858 NEVER (metastable)
  retry at one layer only               27.6%    2.45x       344 NEVER (metastable)
  full jitter everywhere                27.6%   19.82x      2890 NEVER (metastable)
  + 10% retry budget                    27.6%    1.28x       274 NEVER (metastable)
  + circuit breaker                     82.1%    0.84x       114     1s after fault
  all combined (+ bounded queue)        82.5%    0.85x       114     1s after fault
```

Note the honest surprise in that table: **backoff and jitter alone do not stop
a storm** — they change *when* retries arrive, not *how many*. Only bounding
total retry load (budget, breaker, bounded queue) ends it. The simulator
shows this with your numbers instead of asserting it.

## Quick start

```bash
retry-storm init > scenario.json     # starter config to edit
retry-storm preset bad > bad.json    # every layer retries
retry-storm preset good > good.json  # one layer retries, budget + breaker
retry-storm simulate scenario.json
retry-storm simulate scenario.json --sweep          # 0.5x-2x traffic: where does it collapse?
retry-storm simulate scenario.json --format html > report.html
retry-storm scan ./src               # find risky retry shapes in source code
```

Exit codes are CI-friendly: `0` pass, `1` findings at/above `--fail-on`
(default `high`) or score below `--min-score`, `2` bad config/input.

## Scenario format

```json
{
  "name": "checkout chain",
  "seed": 42,
  "traffic": {
    "requests_per_second": 100,
    "duration_seconds": 35,
    "fault_start_seconds": 10,
    "fault_duration_seconds": 5,
    "fault_capacity_factor": 0.05,
    "fault_error_rate": 0.5
  },
  "dependency": {
    "name": "ledger-db",
    "capacity_rps": 200,
    "base_latency_ms": 50,
    "queue_limit": 400
  },
  "layers": [
    {"name": "mobile-app", "attempts": 1, "timeout_ms": 6000, "deadline_ms": 8000},
    {"name": "ledger-client", "attempts": 3, "backoff": "exponential",
     "base_delay_ms": 100, "max_delay_ms": 2000, "jitter": "full",
     "timeout_ms": 1000, "deadline_ms": 4000,
     "idempotent": true, "idempotency_key": true,
     "retry_budget_percent": 10,
     "circuit_breaker": {"failure_threshold": 20, "open_seconds": 5, "half_open_probes": 1}}
  ]
}
```

Layers are outermost-first; the last layer calls the dependency. Per layer:
`attempts`, `backoff` (`none|fixed|exponential`), `base_delay_ms`,
`max_delay_ms`, `jitter` (`none|full|equal|decorrelated`), `timeout_ms`,
`deadline_ms`, `idempotent`, `idempotency_key`, `retry_budget_percent`
(token bucket: retries capped at that % of requests), `circuit_breaker`,
`retry_on`.

## What it checks (RS001–RS018, RS101–RS106)

- **Amplification multiplication** across layers, with analytic expected
  amplification at 50/90/100% leaf failure
- **Non-idempotent retries** without an idempotency key (double-charge risk)
- No backoff / fixed delay / **unjittered** backoff (synchronized waves)
- **No retry budget**, **no circuit breaker**, no timeout, no total deadline
- **Timeout mismatch**: parent gives up before the child can finish,
  guaranteeing wasted downstream work
- Retrying non-retryable 4xx errors
- Simulated **peak load vs capacity**, **metastable non-recovery**, slow
  recovery, **wasted-work %**, unbounded queue
- `scan` mode flags the same shapes in Python/JS/Java/Go/Ruby/PHP/C# source:
  high retry counts, no jitter/backoff/timeout in sight, POST+retry without
  an idempotency key, no breaker/budget

## The model (and its limits)

Discrete-event simulation, seeded and deterministic — same config + seed,
same result, so it can gate CI. User arrivals are Poisson. The dependency is
a FIFO queue whose service slots come from Little's law
(`capacity × base_latency`); during the fault its service time stretches by
`1/fault_capacity_factor` and it returns errors at `fault_error_rate`. The
key mechanism is modeled faithfully: **when a caller times out and retries,
the abandoned downstream work keeps running** and keeps occupying the
dependency. That is what makes failures metastable in real systems.

It is a policy simulator, not a load test: one dependency, one fault window,
no autoscaling, no connection-pool or thread-pool limits per layer, no
cancellation propagation. Use it to compare retry policies and find the
collapse point, then load-test the winner.

## Why

AWS's builders' library, Google's SRE book and every postmortem of a
"mystery" outage that outlived its trigger say the same thing: retries are
load you add exactly when the system can least afford it, they multiply
across layers, and backoff without a budget does not bound them. Existing
tools are runtime libraries (you find out in production) or blog-post
simulations of someone else's numbers. This runs *your* chain, offline, in
CI, before the fault does it for you.

MIT licensed. Zero dependencies. Python ≥ 3.10.

## Contributing

Issues and pull requests are welcome. Please include a minimal reproduction
(input file or scenario) for bugs, and a failing test for behaviour changes.

```bash
pip install -e . pytest
python -m pytest -q
```

Keep changes small and deterministic: no network calls in tests, no new
runtime dependencies without discussion, and never print secret values in
reports or test output.
