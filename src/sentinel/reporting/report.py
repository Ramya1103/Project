"""Console, JSON and HTML quality execution reports."""
from __future__ import annotations

import html
import json
from pathlib import Path

from sentinel.core.models import DatasetReport, Status


def _fmt_records(n: int) -> str:
    return f"{n/1000:.0f}K" if n >= 10_000 else f"{n:,}"


def console_summary(report: DatasetReport) -> str:
    bar = "=" * 72
    lines = [bar, f"SENTINEL - Quality Execution Report   dataset: {report.dataset}",
             f"status: {report.status.upper()}   score: {report.quality_score}/100   "
             f"records: {_fmt_records(report.records)}   duration: {report.duration_seconds:.2f}s",
             f"passed: {len(report.passed)}   failed: {len(report.failed)}", bar]
    for r in report.results:
        mark = "PASS" if r.passed else ("ERR " if r.status == Status.ERROR else "FAIL")
        lines.append(f"  [{mark}] {r.severity.value:8} {r.name:34} {r.message}")
    if report.downstream and report.failed:
        lines.append(f"  downstream impact: {', '.join(report.downstream)}")
    return "\n".join(lines)


def write_json(reports: list[DatasetReport], path: str | Path) -> Path:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps([r.to_dict() for r in reports], indent=2, default=str))
    return p


_CSS = """body{font-family:system-ui,sans-serif;margin:2rem;color:#1b1f24;background:#fafbfc}
h1{margin:0 0 .25rem}.sub{color:#57606a;margin-bottom:1.5rem}
.card{background:#fff;border:1px solid #d8dee4;border-radius:10px;padding:1rem 1.25rem;margin-bottom:1.25rem}
.kpis{display:flex;gap:2rem;margin:.5rem 0 1rem}.kpi b{display:block;font-size:1.6rem}
table{border-collapse:collapse;width:100%}th,td{text-align:left;padding:.4rem .6rem;border-bottom:1px solid #eaeef2;font-size:.9rem}
.pill{padding:.1rem .55rem;border-radius:999px;font-size:.75rem;font-weight:600}
.critical{background:#ffebe9;color:#a40e26}.warning{background:#fff8c5;color:#7d4e00}.info{background:#ddf4ff;color:#0550ae}
.passed{background:#dafbe1;color:#116329}.healthy{background:#dafbe1;color:#116329}"""


def write_html(reports: list[DatasetReport], path: str | Path) -> Path:
    cards = []
    for r in reports:
        rows = "".join(
            f"<tr><td><span class='pill {'passed' if x.passed else x.severity.value}'>"
            f"{'PASS' if x.passed else x.status.value.upper()}</span></td><td>{html.escape(x.severity.value)}</td>"
            f"<td>{html.escape(x.name)}</td><td>{html.escape(x.message)}</td></tr>" for x in r.results)
        dims = " &middot; ".join(f"{k}: {v:.0f}" for k, v in r.scorecard().items())
        down = f"<p><b>Downstream at risk:</b> {html.escape(', '.join(r.downstream))}</p>" if r.downstream and r.failed else ""
        cards.append(
            f"<div class='card'><h2>{html.escape(r.dataset)} <span class='pill {r.status}'>{r.status}</span></h2>"
            f"<div class='kpis'><div class='kpi'><b>{r.quality_score:.1f}</b>quality score</div>"
            f"<div class='kpi'><b>{len(r.passed)}</b>passed</div><div class='kpi'><b>{len(r.failed)}</b>failed</div>"
            f"<div class='kpi'><b>{_fmt_records(r.records)}</b>records</div>"
            f"<div class='kpi'><b>{r.duration_seconds:.1f}s</b>duration</div></div>"
            f"<p class='sub'>{dims}</p>{down}<table><tr><th></th><th>severity</th><th>check</th><th>detail</th></tr>{rows}</table></div>")
    page = (f"<!doctype html><meta charset='utf-8'><title>Sentinel report</title><style>{_CSS}</style>"
            f"<h1>Sentinel - Quality Execution Report</h1><div class='sub'>{len(reports)} dataset(s)</div>{''.join(cards)}")
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(page)
    return p
