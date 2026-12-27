"""Retry Storm Lab core: deterministic discrete-event simulation of retry
policies across a whole call chain, plus static findings and what-if fixes.

Model, in one paragraph: user requests arrive as a seeded Poisson process and
traverse a chain of layers (mobile -> gateway -> service -> dependency
client). Every layer may retry. A layer attempt succeeds only if the layer
below it succeeds before the layer's timeout; when a caller times out and
retries, the abandoned downstream work *keeps running* and keeps occupying
the dependency -- that wasted work is the engine of a metastable retry storm.
The dependency is a FIFO queue with a fixed number of service slots derived
from capacity and base latency (Little's law); during the fault window its
service time stretches and/or it returns errors. Retry budgets are token
buckets, circuit breakers are per-layer state machines, deadlines bound the
whole invocation. Nothing here touches a network or a real service.
"""
from __future__ import annotations

import copy
import heapq
import math
import os
import random
import re
from collections import deque

SEVERITIES = ["low", "medium", "high", "critical"]
DEDUCT = {"critical": 25, "high": 15, "medium": 8, "low": 3}
MAX_EVENTS = 1_500_000


class ConfigError(ValueError):
    pass


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------

def _num(value, name, minimum=None):
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ConfigError(f"{name} must be a number")
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return float(value)


def normalize_config(raw):
    if not isinstance(raw, dict):
        raise ConfigError("config must be a JSON object")
    traffic = raw.get("traffic") or {}
    dep = raw.get("dependency") or {}
    layers_raw = raw.get("layers")
    if not isinstance(layers_raw, list) or not layers_raw:
        raise ConfigError("config needs a non-empty 'layers' list (outermost first)")

    cfg = {
        "name": str(raw.get("name") or "retry-storm scenario"),
        "seed": int(raw.get("seed", 42)),
        "traffic": {
            "requests_per_second": _num(traffic.get("requests_per_second", 100), "traffic.requests_per_second", 0.01),
            "duration_seconds": _num(traffic.get("duration_seconds", 30), "traffic.duration_seconds", 1),
            "fault_start_seconds": _num(traffic.get("fault_start_seconds", 10), "traffic.fault_start_seconds", 0),
            "fault_duration_seconds": _num(traffic.get("fault_duration_seconds", 5), "traffic.fault_duration_seconds", 0),
            "fault_capacity_factor": _num(traffic.get("fault_capacity_factor", 0.1), "traffic.fault_capacity_factor", 0.001),
            "fault_error_rate": _num(traffic.get("fault_error_rate", 0.0), "traffic.fault_error_rate", 0),
        },
        "dependency": {
            "name": str(dep.get("name") or "dependency"),
            "capacity_rps": _num(dep.get("capacity_rps", 150), "dependency.capacity_rps", 0.01),
            "base_latency_ms": _num(dep.get("base_latency_ms", 50), "dependency.base_latency_ms", 0.1),
            "queue_limit": dep.get("queue_limit"),
        },
        "layers": [],
    }
    if cfg["traffic"]["fault_error_rate"] > 1:
        raise ConfigError("traffic.fault_error_rate must be between 0 and 1")
    ql = cfg["dependency"]["queue_limit"]
    if ql is not None:
        cfg["dependency"]["queue_limit"] = int(_num(ql, "dependency.queue_limit", 0))

    for i, layer in enumerate(layers_raw):
        if not isinstance(layer, dict):
            raise ConfigError(f"layers[{i}] must be an object")
        backoff = str(layer.get("backoff", "exponential")).lower()
        jitter = str(layer.get("jitter", "none")).lower()
        if backoff not in ("none", "fixed", "exponential"):
            raise ConfigError(f"layers[{i}].backoff must be none|fixed|exponential")
        if jitter not in ("none", "full", "equal", "decorrelated"):
            raise ConfigError(f"layers[{i}].jitter must be none|full|equal|decorrelated")
        breaker = layer.get("circuit_breaker")
        if breaker is not None:
            if not isinstance(breaker, dict):
                raise ConfigError(f"layers[{i}].circuit_breaker must be an object or null")
            breaker = {
                "failure_threshold": int(_num(breaker.get("failure_threshold", 20), "circuit_breaker.failure_threshold", 1)),
                "open_seconds": _num(breaker.get("open_seconds", 5), "circuit_breaker.open_seconds", 0),
                "half_open_probes": int(_num(breaker.get("half_open_probes", 1), "circuit_breaker.half_open_probes", 1)),
            }
        budget = layer.get("retry_budget_percent")
        cfg["layers"].append({
            "name": str(layer.get("name") or f"layer-{i + 1}"),
            "attempts": int(_num(layer.get("attempts", 1), f"layers[{i}].attempts", 1)),
            "backoff": backoff,
            "base_delay_ms": _num(layer.get("base_delay_ms", 100), f"layers[{i}].base_delay_ms", 0),
            "max_delay_ms": _num(layer.get("max_delay_ms", 2000), f"layers[{i}].max_delay_ms", 0),
            "jitter": jitter,
            "timeout_ms": (None if layer.get("timeout_ms") is None else _num(layer["timeout_ms"], f"layers[{i}].timeout_ms", 0)),
            "deadline_ms": (None if layer.get("deadline_ms") is None else _num(layer["deadline_ms"], f"layers[{i}].deadline_ms", 0)),
            "idempotent": bool(layer.get("idempotent", True)),
            "idempotency_key": bool(layer.get("idempotency_key", False)),
            "retry_budget_percent": (None if budget is None else _num(budget, f"layers[{i}].retry_budget_percent", 0)),
            "circuit_breaker": breaker,
            "retry_on": [str(x).lower() for x in (layer.get("retry_on") or ["5xx", "timeout", "429"])],
        })
    return cfg


def effective_attempts(layer):
    """A non-idempotent operation without an idempotency key must run once."""
    if not layer["idempotent"] and not layer["idempotency_key"]:
        return 1
    return layer["attempts"]


def worst_case_amplification(cfg):
    total = 1
    for layer in cfg["layers"]:
        total *= effective_attempts(layer)
    return total


def expected_amplification(cfg, leaf_failure_prob):
    """Analytic expected leaf calls per user request at a given leaf failure
    probability, folding failure probability up the chain: an invocation
    fails only if every attempt fails."""
    fail = leaf_failure_prob
    expected = 1.0
    for layer in reversed(cfg["layers"]):
        a = effective_attempts(layer)
        if fail >= 1.0:
            exp_attempts = float(a)
        elif fail <= 0.0:
            exp_attempts = 1.0
        else:
            exp_attempts = (1.0 - fail ** a) / (1.0 - fail)
        expected *= exp_attempts
        fail = fail ** a
    return expected


def worst_case_duration_ms(layer):
    """Longest one invocation of this layer can run: every attempt timing out
    plus every backoff wait (pre-jitter ceiling)."""
    a = effective_attempts(layer)
    timeout = layer["timeout_ms"] or 0
    waits = 0.0
    for k in range(1, a):
        if layer["backoff"] == "fixed":
            waits += layer["base_delay_ms"]
        elif layer["backoff"] == "exponential":
            waits += min(layer["max_delay_ms"], layer["base_delay_ms"] * (2 ** (k - 1)))
    total = a * timeout + waits
    if layer["deadline_ms"]:
        total = min(total, layer["deadline_ms"])
    return total


# --------------------------------------------------------------------------
# Simulation
# --------------------------------------------------------------------------

class _Invocation:
    __slots__ = ("layer", "req_id", "start", "deadline", "parent_attempt",
                 "attempt_no", "resolved", "prev_delay_ms")

    def __init__(self, layer, req_id, start, deadline, parent_attempt):
        self.layer = layer
        self.req_id = req_id
        self.start = start
        self.deadline = deadline
        self.parent_attempt = parent_attempt
        self.attempt_no = 0
        self.resolved = False
        self.prev_delay_ms = None


class _Attempt:
    __slots__ = ("invocation", "number", "start", "resolved", "is_probe")

    def __init__(self, invocation, number, start):
        self.invocation = invocation
        self.number = number
        self.start = start
        self.resolved = False
        self.is_probe = False


class _LayerState:
    __slots__ = ("budget_tokens", "budget_cap", "consecutive_failures",
                 "open_until", "probes_inflight", "trips")

    def __init__(self, budget_cap):
        self.budget_cap = budget_cap
        self.budget_tokens = budget_cap / 2.0
        self.consecutive_failures = 0
        self.open_until = -1.0
        self.probes_inflight = 0
        self.trips = 0


def simulate(cfg, seed=None):
    seed = cfg["seed"] if seed is None else seed
    traffic, dep, layers = cfg["traffic"], cfg["dependency"], cfg["layers"]
    rps = traffic["requests_per_second"]
    duration = traffic["duration_seconds"]
    fault_start = traffic["fault_start_seconds"]
    fault_end = fault_start + traffic["fault_duration_seconds"]
    horizon = duration + 30.0

    arrival_rng = random.Random(seed)
    rng = random.Random(seed + 1)
    arrivals = []
    t = 0.0
    while True:
        t += arrival_rng.expovariate(rps)
        if t >= duration:
            break
        arrivals.append(t)

    # Dependency queue: slots from Little's law, FIFO.
    base_service = dep["base_latency_ms"] / 1000.0
    slots = max(1, round(dep["capacity_rps"] * base_service))
    slot_free = [0.0] * slots
    heapq.heapify(slot_free)
    waiting_starts = deque()  # start times of queued jobs, non-decreasing

    states = []
    for layer in layers:
        if layer["retry_budget_percent"] is None:
            states.append(_LayerState(0.0))
        else:
            cap = max(20.0, rps * layer["retry_budget_percent"] / 100.0 * 5.0)
            states.append(_LayerState(cap))

    m = {
        "user_requests": len(arrivals),
        "user_succeeded": 0,
        "user_failed": 0,
        "user_unresolved": 0,
        "attempts_per_layer": [0] * len(layers),
        "retries_per_layer": [0] * len(layers),
        "leaf_jobs": 0,
        "leaf_rejected_queue_full": 0,
        "wasted_jobs": 0,
        "late_completions": 0,
        "budget_denied": 0,
        "breaker_rejections": 0,
        "breaker_trips": 0,
        "deadline_stops": 0,
        "peak_queue": 0,
        "leaf_arrivals_per_second": {},
        "completions_per_second": {},  # sec -> [success, failure]
        "latencies_ms": [],
        "events_processed": 0,
        "truncated": False,
    }

    events = []
    seq = 0

    def push(time, kind, payload):
        nonlocal seq
        seq += 1
        heapq.heappush(events, (time, seq, kind, payload))

    for req_id, at in enumerate(arrivals):
        push(at, "arrival", req_id)

    def resolve_invocation(inv, success, now):
        if inv.resolved:
            return
        inv.resolved = True
        if inv.parent_attempt is not None:
            resolve_attempt(inv.parent_attempt, success, now, late_ok=True)
        else:
            bucket = m["completions_per_second"].setdefault(int(now), [0, 0])
            if success:
                m["user_succeeded"] += 1
                bucket[0] += 1
            else:
                m["user_failed"] += 1
                bucket[1] += 1
            m["latencies_ms"].append((now - inv.start) * 1000.0)

    def breaker_update(layer_idx, success, now, was_probe):
        layer, st = layers[layer_idx], states[layer_idx]
        breaker = layer["circuit_breaker"]
        if breaker is None:
            return
        if was_probe:
            st.probes_inflight = max(0, st.probes_inflight - 1)
        if success:
            st.consecutive_failures = 0
            if was_probe:
                st.open_until = -1.0
            return
        if now < st.open_until and not was_probe:
            return  # already open; in-flight failures don't extend it
        st.consecutive_failures += 1
        if was_probe or st.consecutive_failures >= breaker["failure_threshold"]:
            st.open_until = now + breaker["open_seconds"]
            st.consecutive_failures = 0
            st.trips += 1
            m["breaker_trips"] += 1

    def backoff_delay_ms(layer, inv, attempt_no):
        if layer["backoff"] == "none":
            return 0.0
        if layer["backoff"] == "fixed":
            ceiling = layer["base_delay_ms"]
        else:
            ceiling = min(layer["max_delay_ms"],
                          layer["base_delay_ms"] * (2 ** (attempt_no - 1)))
        jitter = layer["jitter"]
        if jitter == "full":
            delay = rng.uniform(0.0, ceiling)
        elif jitter == "equal":
            delay = ceiling / 2.0 + rng.uniform(0.0, ceiling / 2.0)
        elif jitter == "decorrelated":
            prev = inv.prev_delay_ms or layer["base_delay_ms"]
            delay = min(layer["max_delay_ms"], rng.uniform(layer["base_delay_ms"], prev * 3.0))
        else:
            delay = ceiling
        inv.prev_delay_ms = delay
        return delay

    def resolve_attempt(attempt, success, now, late_ok=False):
        inv = attempt.invocation
        if attempt.resolved:
            m["late_completions"] += 1
            return
        attempt.resolved = True
        breaker_update(inv.layer, success, now, attempt.is_probe)
        if success:
            resolve_invocation(inv, True, now)
            return
        layer = layers[inv.layer]
        if attempt.number >= effective_attempts(layer):
            resolve_invocation(inv, False, now)
            return
        # Retry budget: token bucket, retries only while tokens last.
        if layer["retry_budget_percent"] is not None:
            st = states[inv.layer]
            if st.budget_tokens < 1.0:
                m["budget_denied"] += 1
                resolve_invocation(inv, False, now)
                return
            st.budget_tokens -= 1.0
        delay = backoff_delay_ms(layer, inv, attempt.number) / 1000.0
        if inv.deadline is not None and now + delay >= inv.deadline:
            m["deadline_stops"] += 1
            resolve_invocation(inv, False, now)
            return
        m["retries_per_layer"][inv.layer] += 1
        push(now + delay, "retry", inv)

    def start_attempt(inv, now):
        layer_idx = inv.layer
        layer, st = layers[layer_idx], states[layer_idx]
        breaker = layer["circuit_breaker"]
        is_probe = False
        if breaker is not None and st.open_until > now:
            m["breaker_rejections"] += 1
            resolve_invocation(inv, False, now)
            return
        if breaker is not None and st.open_until >= 0 and now >= st.open_until:
            # Half-open: only a few probes may test the dependency.
            if st.probes_inflight >= breaker["half_open_probes"]:
                m["breaker_rejections"] += 1
                resolve_invocation(inv, False, now)
                return
            is_probe = True
            st.probes_inflight += 1
        inv.attempt_no += 1
        attempt = _Attempt(inv, inv.attempt_no, now)
        attempt.is_probe = is_probe
        m["attempts_per_layer"][layer_idx] += 1
        if inv.attempt_no == 1 and layer["retry_budget_percent"] is not None:
            st.budget_tokens = min(st.budget_cap,
                                   st.budget_tokens + layer["retry_budget_percent"] / 100.0)
        timeout = layer["timeout_ms"]
        if timeout is not None:
            push(now + timeout / 1000.0, "timeout", attempt)
        if layer_idx == len(layers) - 1:
            start_leaf_job(attempt, now)
        else:
            child_layer = layers[layer_idx + 1]
            child_deadline = None
            if child_layer["deadline_ms"] is not None:
                child_deadline = now + child_layer["deadline_ms"] / 1000.0
            child = _Invocation(layer_idx + 1, inv.req_id, now, child_deadline, attempt)
            push(now, "invoke", child)

    def start_leaf_job(attempt, now):
        m["leaf_jobs"] += 1
        sec = int(now)
        m["leaf_arrivals_per_second"][sec] = m["leaf_arrivals_per_second"].get(sec, 0) + 1
        while waiting_starts and waiting_starts[0] <= now:
            waiting_starts.popleft()
        if dep["queue_limit"] is not None and len(waiting_starts) >= dep["queue_limit"]:
            m["leaf_rejected_queue_full"] += 1
            push(now, "job_done", (attempt, False))
            return
        earliest = heapq.heappop(slot_free)
        start = max(now, earliest)
        in_fault = fault_start <= start < fault_end
        service = base_service
        if in_fault:
            service = base_service / traffic["fault_capacity_factor"]
        finish = start + service
        heapq.heappush(slot_free, finish)
        if start > now:
            waiting_starts.append(start)
            if len(waiting_starts) > m["peak_queue"]:
                m["peak_queue"] = len(waiting_starts)
        is_error = in_fault and rng.random() < traffic["fault_error_rate"]
        push(finish, "job_done", (attempt, not is_error))

    while events:
        now, _, kind, payload = heapq.heappop(events)
        if now > horizon or m["events_processed"] >= MAX_EVENTS:
            m["truncated"] = True
            break
        m["events_processed"] += 1
        if kind == "arrival":
            layer0 = layers[0]
            deadline = None
            if layer0["deadline_ms"] is not None:
                deadline = now + layer0["deadline_ms"] / 1000.0
            inv = _Invocation(0, payload, now, deadline, None)
            push(now, "invoke", inv)
        elif kind == "invoke":
            start_attempt(payload, now)
        elif kind == "retry":
            start_attempt(payload, now)
        elif kind == "timeout":
            resolve_attempt(payload, False, now)
        elif kind == "job_done":
            attempt, success = payload
            if attempt.resolved:
                m["wasted_jobs"] += 1
            else:
                resolve_attempt(attempt, success, now)

    m["user_unresolved"] = m["user_requests"] - m["user_succeeded"] - m["user_failed"]
    if m["user_unresolved"] > 0:
        m["user_failed"] += m["user_unresolved"]

    # Derived metrics ------------------------------------------------------
    total = max(1, m["user_requests"])
    m["success_rate"] = m["user_succeeded"] / total
    m["amplification"] = m["leaf_jobs"] / total
    m["peak_leaf_rps"] = max(m["leaf_arrivals_per_second"].values(), default=0)
    m["wasted_percent"] = (100.0 * m["wasted_jobs"] / m["leaf_jobs"]) if m["leaf_jobs"] else 0.0
    lat = sorted(m["latencies_ms"])
    def pct(p):
        if not lat:
            return 0.0
        return lat[min(len(lat) - 1, int(p * len(lat)))]
    m["latency_p50_ms"] = pct(0.50)
    m["latency_p95_ms"] = pct(0.95)
    del m["latencies_ms"]

    # Recovery: first pair of consecutive seconds after the fault with
    # >=95% success on meaningful completion volume.
    m["recovery_seconds"] = None
    if traffic["fault_duration_seconds"] > 0:
        good_run = 0
        sec = int(math.ceil(fault_end))
        last_sec = max(m["completions_per_second"], default=sec)
        while sec <= last_sec:
            succ, fail = m["completions_per_second"].get(sec, [0, 0])
            done = succ + fail
            if done >= max(5, rps * 0.2) and succ / done >= 0.95:
                good_run += 1
                if good_run >= 2:
                    m["recovery_seconds"] = max(0.0, (sec - 1) - fault_end)
                    break
            else:
                good_run = 0
            sec += 1
    m["metastable"] = bool(
        traffic["fault_duration_seconds"] > 0
        and m["recovery_seconds"] is None
        and duration > fault_end + 5
    )
    m["fault_end_seconds"] = fault_end
    m["dependency_slots"] = slots
    return m


# --------------------------------------------------------------------------
# Findings
# --------------------------------------------------------------------------

def _finding(code, severity, title, detail, fix):
    return {"code": code, "severity": severity, "title": title,
            "detail": detail, "fix": fix}


def analyze(cfg, m):
    layers, dep, traffic = cfg["layers"], cfg["dependency"], cfg["traffic"]
    findings = []
    retrying = [l for l in layers if effective_attempts(l) > 1]
    worst = worst_case_amplification(cfg)

    if len(retrying) > 1 and worst >= 9:
        chain = " x ".join(str(effective_attempts(l)) for l in layers)
        findings.append(_finding(
            "RS001", "critical" if worst >= 27 else "high",
            f"Retries multiply across {len(retrying)} layers: {chain} = {worst}x worst-case amplification",
            f"One user request can become {worst} calls to {dep['name']} when it is failing. "
            "Each layer's retry re-runs every retry below it.",
            "Retry at one layer only (usually closest to the dependency); make other layers fail fast."))
    for layer in layers:
        a = effective_attempts(layer)
        if layer["attempts"] > 1 and not layer["idempotent"] and not layer["idempotency_key"]:
            findings.append(_finding(
                "RS002", "critical",
                f"'{layer['name']}' retries a non-idempotent operation without an idempotency key",
                f"{layer['attempts']} attempts are configured; a timeout after the server committed "
                "means the retry can double-charge / double-create. Simulation capped it to 1 attempt.",
                "Send a client-generated idempotency key, or do not retry this operation."))
        if a > 1 and layer["backoff"] == "none":
            findings.append(_finding(
                "RS003", "high",
                f"'{layer['name']}' retries immediately (no backoff)",
                "Instant retries hit the dependency while it is still failing and add load at the worst moment.",
                "Use capped exponential backoff with full jitter."))
        elif a > 1 and layer["backoff"] == "fixed":
            findings.append(_finding(
                "RS004", "high" if layer["jitter"] == "none" else "medium",
                f"'{layer['name']}' uses fixed-delay retries",
                "Every client that failed together retries together, in synchronized waves.",
                "Use exponential backoff with full jitter: sleep = random(0, min(cap, base * 2^attempt))."))
        elif a > 1 and layer["jitter"] == "none":
            findings.append(_finding(
                "RS005", "medium",
                f"'{layer['name']}' backoff has no jitter",
                "Unjittered exponential backoff still synchronizes clients that failed at the same moment.",
                "Add full jitter (AWS SDK style) to spread the retry wave."))
        if a > 3:
            findings.append(_finding(
                "RS006", "medium",
                f"'{layer['name']}' allows {a} attempts",
                "Beyond ~3 attempts the success gain is tiny and the load cost is linear.",
                "Cap at 3 attempts and spend the effort on budgets/breakers instead."))
        if a > 1 and layer["retry_budget_percent"] is None:
            findings.append(_finding(
                "RS007", "high",
                f"'{layer['name']}' has no retry budget",
                "Backoff changes when retries arrive, not how many. In a full outage every request "
                "uses every attempt and load grows to the amplification ceiling.",
                "Add a token-bucket retry budget (e.g. retries <= 10% of requests, Google SRE style)."))
        if a > 1 and layer["circuit_breaker"] is None:
            findings.append(_finding(
                "RS008", "medium",
                f"'{layer['name']}' has no circuit breaker",
                "Nothing stops retries into a dependency that is down for everyone; recovery waits "
                "for every client to exhaust its attempts.",
                "Add a circuit breaker: open after repeated failures, half-open with a few probes."))
        if layer["timeout_ms"] is None:
            findings.append(_finding(
                "RS009", "high" if a > 1 else "medium",
                f"'{layer['name']}' has no timeout",
                "A hung dependency hangs this layer; threads/connections pile up behind it.",
                "Set a per-attempt timeout from the dependency's observed p99 latency."))
        if a > 1 and layer["deadline_ms"] is None:
            findings.append(_finding(
                "RS010", "medium",
                f"'{layer['name']}' retries without a total deadline",
                "Attempts plus backoff can run far longer than any caller will wait; the late work is wasted.",
                "Set a total deadline covering all attempts and stop retrying past it."))
        bad_retry_on = [x for x in layer["retry_on"] if x in ("4xx", "400", "401", "403", "404", "422")]
        if a > 1 and bad_retry_on:
            findings.append(_finding(
                "RS011", "medium",
                f"'{layer['name']}' retries non-retryable errors ({', '.join(bad_retry_on)})",
                "Client errors do not heal by repetition; retrying them is pure load.",
                "Retry only timeouts, connection errors, 429 and 5xx."))
    # Timeout mismatch: a parent that gives up before its child can finish
    # guarantees abandoned (wasted) downstream work on every slow call.
    for i in range(len(layers) - 1):
        parent, child = layers[i], layers[i + 1]
        if parent["timeout_ms"] is not None:
            child_worst = worst_case_duration_ms(child)
            if child_worst > parent["timeout_ms"] and effective_attempts(child) > 1:
                findings.append(_finding(
                    "RS012", "high",
                    f"'{parent['name']}' times out at {parent['timeout_ms']:.0f}ms but '{child['name']}' can run {child_worst:.0f}ms",
                    "The parent retries while the child is still working; the child's eventual "
                    "result is discarded and its load was wasted.",
                    "Make parent timeout > child worst case, or shrink child attempts/deadline."))
    # Simulation-driven findings
    if m["peak_leaf_rps"] > dep["capacity_rps"] * 1.5:
        findings.append(_finding(
            "RS013", "critical" if m["peak_leaf_rps"] > dep["capacity_rps"] * 3 else "high",
            f"Simulated peak load {m['peak_leaf_rps']} rps vs {dep['name']} capacity {dep['capacity_rps']:.0f} rps",
            f"Amplification reached {m['amplification']:.1f}x per user request; the queue peaked at "
            f"{m['peak_queue']} waiting jobs.",
            "Cut amplification (one retry layer + budget + breaker) or add capacity headroom."))
    if m["metastable"]:
        findings.append(_finding(
            "RS014", "critical",
            "Metastable failure: system did not recover after the fault ended",
            f"The fault lasted {traffic['fault_duration_seconds']:.0f}s but success never returned to "
            ">=95% afterwards -- retries kept the dependency saturated on their own. "
            "Fixing the original fault would not end this outage.",
            "Bound retries (budget), trip a breaker, and bound the queue so stale work is shed."))
    elif m["recovery_seconds"] is not None and traffic["fault_duration_seconds"] > 0 \
            and m["recovery_seconds"] > max(10.0, traffic["fault_duration_seconds"] * 3):
        findings.append(_finding(
            "RS015", "medium",
            f"Slow recovery: {m['recovery_seconds']:.0f}s after a {traffic['fault_duration_seconds']:.0f}s fault",
            "Backlog of retry work kept the dependency busy long after it healed.",
            "Shed stale work with a bounded queue and cap retries with a budget."))
    if m["wasted_percent"] > 20:
        findings.append(_finding(
            "RS016", "high",
            f"{m['wasted_percent']:.0f}% of dependency work was wasted",
            f"{m['wasted_jobs']} jobs finished after their caller had already timed out and retried; "
            "that capacity served nobody.",
            "Align timeouts down the chain and propagate deadlines/cancellation."))
    if dep["queue_limit"] is None and m["peak_queue"] > dep["capacity_rps"]:
        findings.append(_finding(
            "RS017", "medium",
            f"'{dep['name']}' queue is unbounded (peaked at {m['peak_queue']} waiting)",
            "An unbounded queue converts overload into latency, latency into timeouts, "
            "and timeouts into more retries.",
            "Bound the queue and reject fast (503) so clients back off instead of piling up."))
    # Requests arriving during the fault itself may legitimately fail; flag
    # only when losses run well beyond the fault's share of the window.
    fault_share = traffic["fault_duration_seconds"] / max(1.0, traffic["duration_seconds"])
    success_floor = 0.95 - 1.5 * fault_share
    if m["success_rate"] < success_floor and traffic["fault_duration_seconds"] > 0:
        findings.append(_finding(
            "RS018", "high" if m["success_rate"] < 0.7 else "medium",
            f"Only {m['success_rate'] * 100:.0f}% of user requests succeeded in simulation",
            "Includes the fault window; a healthy retry policy should confine damage to the fault itself.",
            "See the what-if table: the combined fix usually recovers most of this."))

    # Dedupe identical codes per layer already distinct; cap score deduction per code.
    score = 100
    seen_codes = {}
    for f in findings:
        seen_codes[f["code"]] = max(seen_codes.get(f["code"], 0), DEDUCT[f["severity"]])
    score = max(0, 100 - sum(seen_codes.values()))
    grade = "A" if score >= 90 else "B" if score >= 75 else "C" if score >= 60 else "D" if score >= 40 else "F"
    if any(f["severity"] == "critical" for f in findings) or score < 50:
        verdict = "BLOCK"
    elif any(f["severity"] in ("high", "medium") for f in findings) or score < 85:
        verdict = "REVIEW"
    else:
        verdict = "PASS"
    findings.sort(key=lambda f: (-SEVERITIES.index(f["severity"]), f["code"]))
    return findings, score, grade, verdict


# --------------------------------------------------------------------------
# What-if fixes and sensitivity sweep
# --------------------------------------------------------------------------

def _variant(cfg, mutate):
    clone = copy.deepcopy(cfg)
    mutate(clone)
    return clone


def what_if(cfg, seed=None):
    def one_layer(c):
        retrying = [i for i, l in enumerate(c["layers"]) if effective_attempts(l) > 1]
        if len(retrying) > 1:
            keep = retrying[-1]
            for i in retrying:
                if i != keep:
                    c["layers"][i]["attempts"] = 1

    def full_jitter(c):
        for l in c["layers"]:
            if effective_attempts(l) > 1:
                if l["backoff"] == "none":
                    l["backoff"] = "exponential"
                l["jitter"] = "full"

    def budget(c):
        for l in c["layers"]:
            if effective_attempts(l) > 1 and l["retry_budget_percent"] is None:
                l["retry_budget_percent"] = 10.0

    def breaker(c):
        for l in c["layers"]:
            if effective_attempts(l) > 1 and l["circuit_breaker"] is None:
                l["circuit_breaker"] = {"failure_threshold": 20, "open_seconds": 5.0,
                                        "half_open_probes": 1}

    def combined(c):
        one_layer(c)
        full_jitter(c)
        budget(c)
        breaker(c)
        if c["dependency"]["queue_limit"] is None:
            c["dependency"]["queue_limit"] = int(c["dependency"]["capacity_rps"] * 2)

    variants = [
        ("retry at one layer only", one_layer),
        ("full jitter everywhere", full_jitter),
        ("+ 10% retry budget", budget),
        ("+ circuit breaker", breaker),
        ("all combined (+ bounded queue)", combined),
    ]
    rows = []
    for label, mutate in variants:
        vc = _variant(cfg, mutate)
        vm = simulate(vc, seed=seed)
        rows.append({"variant": label, "metrics": _public_metrics(vm)})
    return rows


def sweep(cfg, multipliers=(0.5, 0.75, 1.0, 1.25, 1.5, 2.0), seed=None):
    rows = []
    for mult in multipliers:
        clone = copy.deepcopy(cfg)
        clone["traffic"]["requests_per_second"] *= mult
        vm = simulate(clone, seed=seed)
        rows.append({"traffic_multiplier": mult,
                     "requests_per_second": clone["traffic"]["requests_per_second"],
                     "metrics": _public_metrics(vm)})
    return rows


def _public_metrics(m):
    return {
        "user_requests": m["user_requests"],
        "success_rate": round(m["success_rate"], 4),
        "amplification": round(m["amplification"], 2),
        "peak_leaf_rps": m["peak_leaf_rps"],
        "peak_queue": m["peak_queue"],
        "wasted_percent": round(m["wasted_percent"], 1),
        "recovery_seconds": m["recovery_seconds"],
        "metastable": m["metastable"],
    }


def run_scenario(cfg, seed=None, include_what_if=True, include_sweep=False):
    m = simulate(cfg, seed=seed)
    findings, score, grade, verdict = analyze(cfg, m)
    result = {
        "name": cfg["name"],
        "seed": cfg["seed"] if seed is None else seed,
        "verdict": verdict,
        "score": score,
        "grade": grade,
        "worst_case_amplification": worst_case_amplification(cfg),
        "expected_amplification": {
            "leaf_failure_50pct": round(expected_amplification(cfg, 0.5), 2),
            "leaf_failure_90pct": round(expected_amplification(cfg, 0.9), 2),
            "leaf_failure_100pct": round(expected_amplification(cfg, 1.0), 2),
        },
        "metrics": {k: v for k, v in m.items()
                    if k not in ("leaf_arrivals_per_second", "completions_per_second")},
        "leaf_arrivals_per_second": {str(k): v for k, v in sorted(m["leaf_arrivals_per_second"].items())},
        "completions_per_second": {str(k): v for k, v in sorted(m["completions_per_second"].items())},
        "findings": findings,
        "config": cfg,
    }
    result["metrics"]["success_rate"] = round(m["success_rate"], 4)
    result["metrics"]["amplification"] = round(m["amplification"], 2)
    result["metrics"]["wasted_percent"] = round(m["wasted_percent"], 1)
    if include_what_if:
        result["what_if"] = what_if(cfg, seed=seed)
    if include_sweep:
        result["sweep"] = sweep(cfg, seed=seed)
    return result


# --------------------------------------------------------------------------
# Code scan: find retry configuration in source, flag the risky shapes
# --------------------------------------------------------------------------

_SCAN_EXTS = {".py", ".js", ".ts", ".tsx", ".java", ".go", ".rb", ".php", ".cs", ".kt"}
_SCAN_SKIP_DIRS = {".git", "node_modules", "vendor", "__pycache__", ".venv", "venv", "dist", "build"}
_ATTEMPTS_RE = re.compile(
    r"(?:max[_ ]?retries|retry[_ ]?count|retries|attempts|total)\s*[:=]\s*(\d+)", re.I)
_RETRY_HINT_RE = re.compile(
    r"max[_ ]?retries|retry[_ ]?count|tenacity|polly|resilience4j|axios-retry|"
    r"@retry|RetryAdapter|urllib3\.util\.retry|wait_exponential|retrying|Retry\(", re.I)


def scan_code(root):
    findings = []
    files_scanned = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in _SCAN_SKIP_DIRS]
        for name in filenames:
            if os.path.splitext(name)[1].lower() not in _SCAN_EXTS:
                continue
            path = os.path.join(dirpath, name)
            try:
                if os.path.getsize(path) > 512_000:
                    continue
                with open(path, encoding="utf-8", errors="ignore") as fh:
                    text = fh.read()
            except OSError:
                continue
            files_scanned += 1
            if not _RETRY_HINT_RE.search(text):
                continue
            rel = os.path.relpath(path, root)
            attempts = [int(x) for x in _ATTEMPTS_RE.findall(text)]
            max_attempts = max(attempts) if attempts else None
            has_jitter = bool(re.search(r"jitter|random", text, re.I))
            has_backoff = bool(re.search(r"backoff|exponential|wait_exponential|sleep", text, re.I))
            has_timeout = bool(re.search(r"timeout", text, re.I))
            has_breaker = bool(re.search(r"circuit.?breaker|resilience4j|polly", text, re.I))
            has_budget = bool(re.search(r"retry.?budget|token.?bucket|quota", text, re.I))
            posts = bool(re.search(r"\.post\(|method\s*[:=]\s*['\"]POST", text, re.I))
            has_idem = bool(re.search(r"idempotency", text, re.I))
            if max_attempts is not None and max_attempts >= 4:
                findings.append(_finding(
                    "RS101", "medium",
                    f"{rel}: retry count {max_attempts} is high",
                    "Each extra attempt multiplies load during an outage.",
                    "Cap attempts at 3; add a retry budget and circuit breaker."))
            if not has_jitter:
                findings.append(_finding(
                    "RS102", "medium",
                    f"{rel}: retries with no jitter in sight",
                    "Clients that fail together will retry together in synchronized waves.",
                    "Use full jitter: sleep = random(0, min(cap, base * 2^attempt))."))
            if not has_backoff:
                findings.append(_finding(
                    "RS103", "high",
                    f"{rel}: retries with no backoff in sight",
                    "Immediate retries add load at the exact moment the dependency is failing.",
                    "Add capped exponential backoff with full jitter."))
            if not has_timeout:
                findings.append(_finding(
                    "RS104", "medium",
                    f"{rel}: retry code with no timeout in sight",
                    "Without a per-attempt timeout, hung calls pile up behind the retry loop.",
                    "Set explicit connect/read timeouts and a total deadline."))
            if posts and not has_idem:
                findings.append(_finding(
                    "RS105", "high",
                    f"{rel}: POST + retry, no idempotency key in sight",
                    "A retry after a timeout can repeat a committed write (double charge/create).",
                    "Send a client-generated idempotency key or do not retry writes."))
            if not has_breaker and not has_budget:
                findings.append(_finding(
                    "RS106", "low",
                    f"{rel}: no circuit breaker or retry budget in sight",
                    "Nothing caps total retry load when the dependency is down for everyone.",
                    "Add a token-bucket retry budget (<=10%) and/or a circuit breaker."))
    findings.sort(key=lambda f: (-SEVERITIES.index(f["severity"]), f["code"], f["title"]))
    return {"root": root, "files_scanned": files_scanned, "findings": findings}
