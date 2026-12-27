"""Table / Markdown / HTML rendering. HTML is self-contained, no JS."""
from __future__ import annotations

import html


def _recovery(m):
    if m.get("metastable"):
        return "NEVER (metastable)"
    if m.get("recovery_seconds") is None:
        return "n/a"
    return f"{m['recovery_seconds']:.0f}s after fault"


def render_table(result):
    m = result["metrics"]
    cfg = result["config"]
    lines = []
    lines.append(f"Retry Storm Lab -- {result['name']}")
    lines.append(f"Verdict: {result['verdict']}   Score: {result['score']}/100 ({result['grade']})   Seed: {result['seed']}")
    lines.append("")
    lines.append(f"Worst-case amplification: {result['worst_case_amplification']}x per user request")
    exp = result["expected_amplification"]
    lines.append(f"Expected amplification: {exp['leaf_failure_50pct']}x at 50% leaf failure, "
                 f"{exp['leaf_failure_90pct']}x at 90%, {exp['leaf_failure_100pct']}x at 100%")
    lines.append("")
    lines.append(f"Simulated {m['user_requests']} user requests at "
                 f"{cfg['traffic']['requests_per_second']:.0f} rps; fault "
                 f"{cfg['traffic']['fault_start_seconds']:.0f}s-{m['fault_end_seconds']:.0f}s "
                 f"against {cfg['dependency']['name']} (capacity {cfg['dependency']['capacity_rps']:.0f} rps)")
    lines.append(f"  success rate        {m['success_rate'] * 100:.1f}%")
    lines.append(f"  amplification       {m['amplification']}x ({m['leaf_jobs']} dependency jobs)")
    lines.append(f"  peak load           {m['peak_leaf_rps']} rps")
    lines.append(f"  peak queue          {m['peak_queue']} waiting")
    lines.append(f"  wasted work         {m['wasted_percent']}% ({m['wasted_jobs']} jobs finished after caller gave up)")
    lines.append(f"  latency p50 / p95   {m['latency_p50_ms']:.0f}ms / {m['latency_p95_ms']:.0f}ms")
    lines.append(f"  recovery            {_recovery(m)}")
    if m["breaker_trips"] or m["budget_denied"] or m["deadline_stops"]:
        lines.append(f"  defenses fired      breaker trips {m['breaker_trips']}, "
                     f"budget denials {m['budget_denied']}, deadline stops {m['deadline_stops']}")
    if result.get("what_if"):
        lines.append("")
        lines.append("What-if fixes (same traffic, same fault, same seed):")
        lines.append(f"  {'variant':<34} {'success':>8} {'amplif.':>8} {'peak rps':>9} {'recovery':>18}")
        base = {"variant": "current config", "metrics": {
            "success_rate": m["success_rate"], "amplification": m["amplification"],
            "peak_leaf_rps": m["peak_leaf_rps"], "recovery_seconds": m["recovery_seconds"],
            "metastable": m["metastable"]}}
        for row in [base] + result["what_if"]:
            vm = row["metrics"]
            lines.append(f"  {row['variant']:<34} {vm['success_rate'] * 100:>7.1f}% "
                         f"{vm['amplification']:>7}x {vm['peak_leaf_rps']:>9} {_recovery(vm):>18}")
    if result.get("sweep"):
        lines.append("")
        lines.append("Traffic sweep (where does it collapse?):")
        for row in result["sweep"]:
            vm = row["metrics"]
            lines.append(f"  {row['traffic_multiplier']:.2f}x traffic ({row['requests_per_second']:.0f} rps): "
                         f"success {vm['success_rate'] * 100:.1f}%, peak {vm['peak_leaf_rps']} rps, "
                         f"recovery {_recovery(vm)}")
    lines.append("")
    if result["findings"]:
        lines.append(f"Findings ({len(result['findings'])}):")
        for f in result["findings"]:
            lines.append(f"  [{f['severity'].upper()}] {f['code']} {f['title']}")
            lines.append(f"      {f['detail']}")
            lines.append(f"      Fix: {f['fix']}")
    else:
        lines.append("Findings: none. This retry policy survives the simulated fault.")
    return "\n".join(lines) + "\n"


def render_markdown(result):
    m = result["metrics"]
    out = [f"# Retry Storm Lab -- {result['name']}", "",
           f"**Verdict: {result['verdict']}** | Score {result['score']}/100 ({result['grade']}) | "
           f"Worst-case amplification {result['worst_case_amplification']}x", "",
           "| Metric | Value |", "|---|---|",
           f"| Success rate | {m['success_rate'] * 100:.1f}% |",
           f"| Amplification | {m['amplification']}x |",
           f"| Peak load | {m['peak_leaf_rps']} rps |",
           f"| Peak queue | {m['peak_queue']} |",
           f"| Wasted work | {m['wasted_percent']}% |",
           f"| Recovery | {_recovery(m)} |", ""]
    if result.get("what_if"):
        out += ["## What-if fixes", "",
                "| Variant | Success | Amplification | Peak rps | Recovery |",
                "|---|---|---|---|---|"]
        for row in result["what_if"]:
            vm = row["metrics"]
            out.append(f"| {row['variant']} | {vm['success_rate'] * 100:.1f}% | "
                       f"{vm['amplification']}x | {vm['peak_leaf_rps']} | {_recovery(vm)} |")
        out.append("")
    out += ["## Findings", ""]
    if not result["findings"]:
        out.append("None.")
    for f in result["findings"]:
        out.append(f"- **[{f['severity'].upper()}] {f['code']} {f['title']}** -- {f['detail']} Fix: {f['fix']}")
    return "\n".join(out) + "\n"


def _svg_chart(result):
    arrivals = {int(k): v for k, v in result["leaf_arrivals_per_second"].items()}
    if not arrivals:
        return ""
    capacity = result["config"]["dependency"]["capacity_rps"]
    max_sec = max(arrivals)
    max_val = max(max(arrivals.values()), capacity) * 1.1
    w, h, pad = 720, 220, 30
    def x(sec):
        return pad + (w - 2 * pad) * (sec / max(1, max_sec))
    def y(val):
        return h - pad - (h - 2 * pad) * (val / max_val)
    points = " ".join(f"{x(s):.1f},{y(arrivals.get(s, 0)):.1f}" for s in range(max_sec + 1))
    fault = result["config"]["traffic"]
    fx1, fx2 = x(fault["fault_start_seconds"]), x(fault["fault_start_seconds"] + fault["fault_duration_seconds"])
    return (
        f'<svg viewBox="0 0 {w} {h}" width="100%" role="img" aria-label="Dependency load per second">'
        f'<rect x="{fx1:.1f}" y="{pad}" width="{max(1, fx2 - fx1):.1f}" height="{h - 2 * pad}" fill="#f3c2c2" opacity="0.6"/>'
        f'<line x1="{pad}" y1="{y(capacity):.1f}" x2="{w - pad}" y2="{y(capacity):.1f}" stroke="#c0392b" stroke-dasharray="5,4"/>'
        f'<text x="{w - pad}" y="{y(capacity) - 4:.1f}" text-anchor="end" font-size="11" fill="#c0392b">capacity {capacity:.0f} rps</text>'
        f'<polyline points="{points}" fill="none" stroke="#2456a6" stroke-width="2"/>'
        f'<text x="{fx1:.1f}" y="{pad - 8}" font-size="11" fill="#7a2020">fault</text>'
        f'<text x="{pad}" y="{h - 8}" font-size="11" fill="#555">seconds</text></svg>')


def render_html(result):
    m = result["metrics"]
    esc = html.escape
    findings = "".join(
        f"<li><strong>[{esc(f['severity'].upper())}] {esc(f['code'])} {esc(f['title'])}</strong>"
        f"<br>{esc(f['detail'])}<br><em>Fix: {esc(f['fix'])}</em></li>"
        for f in result["findings"]) or "<li>None.</li>"
    what_if = ""
    if result.get("what_if"):
        rows = "".join(
            f"<tr><td>{esc(r['variant'])}</td><td>{r['metrics']['success_rate'] * 100:.1f}%</td>"
            f"<td>{r['metrics']['amplification']}x</td><td>{r['metrics']['peak_leaf_rps']}</td>"
            f"<td>{esc(_recovery(r['metrics']))}</td></tr>"
            for r in result["what_if"])
        what_if = (f"<h2>What-if fixes</h2><table><tr><th>Variant</th><th>Success</th>"
                   f"<th>Amplification</th><th>Peak rps</th><th>Recovery</th></tr>{rows}</table>")
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Retry Storm Lab -- {esc(result['name'])}</title>
<style>body{{font-family:system-ui,sans-serif;max-width:820px;margin:2rem auto;padding:0 1rem;color:#1c2430}}
table{{border-collapse:collapse;margin:1rem 0}}td,th{{border:1px solid #ccd;padding:.35rem .7rem;text-align:left}}
.verdict{{font-size:1.4rem;font-weight:700}}li{{margin:.6rem 0}}</style></head><body>
<h1>Retry Storm Lab</h1>
<p class="verdict">{esc(result['verdict'])} -- {result['score']}/100 ({esc(result['grade'])})</p>
<p>{esc(result['name'])} | worst-case amplification {result['worst_case_amplification']}x |
success {m['success_rate'] * 100:.1f}% | peak {m['peak_leaf_rps']} rps |
wasted work {m['wasted_percent']}% | recovery {esc(_recovery(m))}</p>
{_svg_chart(result)}
{what_if}
<h2>Findings</h2><ul>{findings}</ul>
<p><small>Deterministic simulation, seed {result['seed']}. Model: Poisson arrivals, FIFO dependency
queue, abandoned work keeps running after caller timeout. See README for assumptions.</small></p>
</body></html>
"""


def render_scan_table(scan):
    lines = [f"Retry Storm Lab scan -- {scan['root']}",
             f"Files scanned: {scan['files_scanned']}", ""]
    if not scan["findings"]:
        lines.append("No risky retry shapes found.")
    for f in scan["findings"]:
        lines.append(f"  [{f['severity'].upper()}] {f['code']} {f['title']}")
        lines.append(f"      {f['detail']}")
        lines.append(f"      Fix: {f['fix']}")
    return "\n".join(lines) + "\n"
