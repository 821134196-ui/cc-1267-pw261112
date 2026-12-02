"""Tiny dependency-free SVG grouped-bar chart helper for the comparison report."""

from __future__ import annotations

import html
import math
from pathlib import Path
from typing import Sequence, Tuple


def _esc(text: str) -> str:
    return html.escape(str(text), quote=True)


def _text_width(text: str, font_size: float = 12.0) -> float:
    """Approximate rendered width: CJK glyphs ~1em, latin ~0.58em."""
    width = 0.0
    for ch in text:
        width += font_size * (1.0 if ord(ch) > 0x2E7F else 0.58)
    return width


def grouped_bar_svg(
    title: str,
    categories: Sequence[str],
    series: Sequence[Tuple[str, Sequence[float], str]],
    *,
    width: int = 980,
    height: int = 520,
    y_label: str = "value",
    log_y: bool = False,
    value_fmt: str = "{:.0f}",
) -> str:
    """Render a grouped bar chart with a centered top legend."""
    margin_l, margin_r, margin_t, margin_b = 72, 24, 86, 128
    plot_w = width - margin_l - margin_r
    plot_h = height - margin_t - margin_b

    all_values = [v for _, vals, _ in series for v in vals]
    raw_max = max(all_values) if all_values else 1
    if log_y:
        nonzero = [v for v in all_values if v > 0]
        lo = math.floor(math.log10(min(nonzero))) if nonzero else 0
        hi = math.ceil(math.log10(max(raw_max, 1)))
        if hi <= lo:
            hi = lo + 1

        def y_scale(v: float) -> float:
            if v <= 0:
                return margin_t + plot_h
            return margin_t + plot_h * (1 - (math.log10(v) - lo) / (hi - lo))

        ticks = [10**k for k in range(lo, hi + 1)]
    else:
        y_max = raw_max * 1.15 or 1
        if y_max < 10:
            y_max = float(int(y_max) + 1)

        def y_scale(v: float) -> float:
            return margin_t + plot_h * (1 - v / y_max)

        ticks = [y_max * i / 5 for i in range(1, 6)]

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" font-family="Helvetica,Arial,\'Noto Sans CJK SC\',sans-serif">',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="{width/2}" y="30" text-anchor="middle" font-size="18" font-weight="bold" fill="#1a202c">{_esc(title)}</text>',
    ]

    # Legend centered below the title.
    legend_y = 58
    item_widths = [_text_width(name, 12) + 34 for name, _v, _c in series]
    gap = 22
    total_legend_w = sum(item_widths) + gap * (len(series) - 1)
    lx = (width - total_legend_w) / 2
    for (name, _vals, color), iw in zip(series, item_widths):
        parts.append(f'<rect x="{lx:.1f}" y="{legend_y-12}" width="14" height="14" fill="{color}" rx="2"/>')
        parts.append(
            f'<text x="{lx+20:.1f}" y="{legend_y-1}" font-size="12.5" fill="#1a202c">{_esc(name)}</text>'
        )
        lx += iw + gap

    # Gridlines + y ticks.
    for t in ticks:
        y = y_scale(t)
        parts.append(
            f'<line x1="{margin_l}" y1="{y:.1f}" x2="{width-margin_r}" y2="{y:.1f}" '
            f'stroke="#e2e8f0" stroke-width="1"/>'
        )
        label = f"{t:.0e}" if log_y else value_fmt.format(t)
        parts.append(
            f'<text x="{margin_l-8}" y="{y+4:.1f}" text-anchor="end" font-size="11" fill="#4a5568">{_esc(label)}</text>'
        )

    # Axes.
    parts.append(
        f'<line x1="{margin_l}" y1="{margin_t}" x2="{margin_l}" y2="{margin_t+plot_h}" stroke="#2d3748" stroke-width="1.5"/>'
    )
    parts.append(
        f'<line x1="{margin_l}" y1="{margin_t+plot_h}" x2="{width-margin_r}" y2="{margin_t+plot_h}" stroke="#2d3748" stroke-width="1.5"/>'
    )
    parts.append(
        f'<text x="20" y="{margin_t+plot_h/2}" font-size="12" fill="#2d3748" '
        f'transform="rotate(-90 20 {margin_t+plot_h/2})" text-anchor="middle">{_esc(y_label)}</text>'
    )

    n_cat = len(categories)
    group_w = plot_w / max(n_cat, 1)
    n_ser = len(series)
    bar_w = min(48, group_w / (n_ser + 1))
    cluster_w = bar_w * n_ser

    for ci, cat in enumerate(categories):
        cx = margin_l + group_w * ci + group_w / 2
        label_y = margin_t + plot_h + 18
        cat_text = str(cat)
        if _text_width(cat_text, 12) > group_w * 0.9 and len(cat_text) > 10:
            parts.append(
                f'<text x="{cx:.1f}" y="{label_y}" text-anchor="end" font-size="11.5" fill="#2d3748" '
                f'transform="rotate(-26 {cx:.1f} {label_y})">{_esc(cat)}</text>'
            )
        else:
            parts.append(
                f'<text x="{cx:.1f}" y="{label_y}" text-anchor="middle" font-size="12" fill="#2d3748">{_esc(cat)}</text>'
            )
        for si, (name, values, color) in enumerate(series):
            v = values[ci] if ci < len(values) else 0
            x = cx - cluster_w / 2 + si * bar_w
            y = y_scale(v)
            h = margin_t + plot_h - y
            if h < 1 and v > 0:
                h = 1
            parts.append(
                f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w-3:.1f}" height="{h:.1f}" fill="{color}" rx="2">'
                f"<title>{_esc(name)} @ {_esc(cat)}: {_esc(value_fmt.format(v))}</title></rect>"
            )
            if v > 0:
                parts.append(
                    f'<text x="{x + (bar_w-3)/2:.1f}" y="{y-4:.1f}" text-anchor="middle" '
                    f'font-size="9.5" fill="#2d3748">{_esc(value_fmt.format(v))}</text>'
                )

    parts.append("</svg>")
    return "\n".join(parts)


def write_svg(path: str | Path, svg: str) -> None:
    Path(path).write_text(svg, encoding="utf-8")
