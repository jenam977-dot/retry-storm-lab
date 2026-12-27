import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from retry_storm_lab.cli import BAD_PRESET, GOOD_PRESET, main
from retry_storm_lab.core import (
    ConfigError,
    effective_attempts,
    expected_amplification,
    normalize_config,
    run_scenario,
    scan_code,
    simulate,
    worst_case_amplification,
    worst_case_duration_ms,
)
from retry_storm_lab.render import render_html, render_markdown, render_table


def test_worst_case_multiplies_across_layers():
    cfg = normalize_config({
        "layers": [{"name": n, "attempts": 3} for n in ("a", "b", "c", "d")],
    })
    assert worst_case_amplification(cfg) == 81


def test_non_idempotent_without_key_capped_to_one():
    layer = {"name": "pay", "attempts": 3, "idempotent": False}
    cfg = normalize_config({"layers": [layer]})
    assert effective_attempts(cfg["layers"][0]) == 1
    layer["idempotency_key"] = True
    cfg = normalize_config({"layers": [layer]})
    assert effective_attempts(cfg["layers"][0]) == 3


def test_expected_amplification_bounds():
    cfg = normalize_config({"layers": [{"name": "a", "attempts": 3},
                                       {"name": "b", "attempts": 3}]})
    assert expected_amplification(cfg, 0.0) == 1.0
    assert expected_amplification(cfg, 1.0) == 9.0
    mid = expected_amplification(cfg, 0.5)
    assert 1.0 < mid < 9.0


def test_worst_case_duration_includes_backoff():
    cfg = normalize_config({"layers": [{
        "name": "a", "attempts": 3, "timeout_ms": 500,
        "backoff": "exponential", "base_delay_ms": 100, "max_delay_ms": 2000}]})
    assert worst_case_duration_ms(cfg["layers"][0]) == 3 * 500 + 100 + 200


def test_bad_preset_blocks_and_is_metastable():
    result = run_scenario(normalize_config(BAD_PRESET), include_what_if=False)
    assert result["verdict"] == "BLOCK"
    assert result["score"] < 50
    assert result["metrics"]["metastable"] is True
    assert result["metrics"]["amplification"] > 5
    codes = {f["code"] for f in result["findings"]}
    assert {"RS001", "RS002", "RS013", "RS014"} <= codes


def test_good_preset_passes_and_recovers():
    result = run_scenario(normalize_config(GOOD_PRESET), include_what_if=False)
    assert result["verdict"] == "PASS"
    assert result["score"] == 100
    assert result["metrics"]["metastable"] is False
    assert result["metrics"]["recovery_seconds"] is not None
    assert result["metrics"]["amplification"] < 1.5


def test_simulation_is_deterministic():
    cfg = normalize_config(GOOD_PRESET)
    a = simulate(cfg)
    b = simulate(cfg)
    assert a["leaf_jobs"] == b["leaf_jobs"]
    assert a["user_succeeded"] == b["user_succeeded"]
    assert a["peak_leaf_rps"] == b["peak_leaf_rps"]


def test_what_if_combined_beats_current_on_bad():
    result = run_scenario(normalize_config(BAD_PRESET))
    combined = [r for r in result["what_if"] if r["variant"].startswith("all combined")][0]
    assert combined["metrics"]["success_rate"] > result["metrics"]["success_rate"]
    assert combined["metrics"]["metastable"] is False
    jitter = [r for r in result["what_if"] if "jitter" in r["variant"]][0]
    # Backoff/jitter alone does not cap total attempts -- the storm remains.
    assert jitter["metrics"]["amplification"] > 5


def test_no_fault_no_storm():
    raw = json.loads(json.dumps(BAD_PRESET))
    raw["traffic"]["fault_duration_seconds"] = 0
    result = run_scenario(normalize_config(raw), include_what_if=False)
    assert result["metrics"]["success_rate"] > 0.99
    assert result["metrics"]["amplification"] < 1.1


def test_config_validation():
    for bad in ({}, {"layers": []}, {"layers": [{"backoff": "sideways"}]},
                {"layers": [{"jitter": "lots"}]},
                {"traffic": {"fault_error_rate": 2}, "layers": [{"name": "a"}]}):
        try:
            normalize_config(bad)
        except ConfigError:
            continue
        raise AssertionError(f"expected ConfigError for {bad}")


def test_renderers_escape_and_contain_verdict():
    raw = json.loads(json.dumps(GOOD_PRESET))
    raw["name"] = "<script>alert(1)</script>"
    result = run_scenario(normalize_config(raw), include_what_if=False)
    html_out = render_html(result)
    assert "<script>alert(1)</script>" not in html_out
    assert "&lt;script&gt;" in html_out
    assert "PASS" in render_table(result)
    assert "PASS" in render_markdown(result)


def test_scan_flags_risky_retry_code(tmp_path):
    (tmp_path / "client.py").write_text(
        "import requests\n"
        "for attempt in range(5):\n"
        "    r = requests.post(url, json=payload)  # retry loop, max_retries=5\n"
        "    if r.ok: break\n")
    scan = scan_code(str(tmp_path))
    codes = {f["code"] for f in scan["findings"]}
    assert "RS105" in codes  # POST + retry, no idempotency key
    assert "RS102" in codes  # no jitter


def test_cli_exit_codes(tmp_path):
    good = tmp_path / "good.json"
    bad = tmp_path / "bad.json"
    good.write_text(json.dumps(GOOD_PRESET))
    bad.write_text(json.dumps(BAD_PRESET))
    assert main(["simulate", str(good), "--no-what-if"]) == 0
    assert main(["simulate", str(bad), "--no-what-if"]) == 1
    assert main(["simulate", str(tmp_path / "missing.json")]) == 2
    assert main(["preset", "good"]) == 0
