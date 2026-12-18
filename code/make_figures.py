"""Generate the manuscript SVG figures directly from data/.

Pure Python standard library. If rsvg-convert (librsvg) is installed, also writes
the PDF copies that paper/main.tex includes.
Usage: python3 code/make_figures.py
"""
import json
import math
import shutil
import subprocess
from recovery import recovery_times
from collections import Counter, defaultdict

from paths import DATA_DIR, FIG_DIR, PAPER_DIR

FONT = "-apple-system, BlinkMacSystemFont, 'Helvetica Neue', Arial, sans-serif"


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def make_fig1(stats_v2, stats_v3):
    """Figure 1: Cancellation reduces the deficit under exponential service (depth 3)."""
    e1 = stats_v2["E1"]
    x1 = {}
    for _, d in stats_v3.items():
        k = d["key"]
        if k.get("exp") == "X1" and k.get("depth") == 3:
            x1[k["policy"]] = d

    def get_e1(pol):
        return e1[json.dumps([pol, 3])]

    rows = [
        ("Full jitter at every layer", x1["Full jitter"]["lost"] * 100, x1["Full jitter"]["meta"], 30, False),
        ("Cancellation, leaf cannot abort", x1["Cancellation, leaf cannot abort"]["lost"] * 100, x1["Cancellation, leaf cannot abort"]["meta"], 30, False),
        ("No retries", get_e1("No retries")["lost"] * 100, get_e1("No retries")["meta"], 30, False),
        ("Retry budget", get_e1("Retry budget")["lost"] * 100, get_e1("Retry budget")["meta"], 30, False),
        ("Deadlines + cancellation, leaf cannot abort", x1["Deadlines + cancellation, leaf cannot abort"]["lost"] * 100, x1["Deadlines + cancellation, leaf cannot abort"]["meta"], 30, False),
        ("Deadline propagation only", x1["Deadline propagation"]["lost"] * 100, x1["Deadline propagation"]["meta"], 30, False),
        ("No retries + deadlines + cancellation", x1["No retries + deadlines + cancellation"]["lost"] * 100, x1["No retries + deadlines + cancellation"]["meta"], 30, True),
        ("Cancellation", x1["Cancellation"]["lost"] * 100, x1["Cancellation"]["meta"], 30, True),
        ("Deadlines + cancellation + budget", x1["Deadlines + cancellation + budget"]["lost"] * 100, x1["Deadlines + cancellation + budget"]["meta"], 30, True),
        ("Deadlines + cancellation", x1["Deadlines + cancellation"]["lost"] * 100, x1["Deadlines + cancellation"]["meta"], 30, True),
    ]

    W, H = 760, 410
    x0, x1_px = 290, 680
    bar_w = x1_px - x0
    y0, dy = 72, 27
    benchmark_x = x0 + (2.8 / 100.0) * bar_w

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="26" font-size="14" font-weight="700" fill="#1a1a1a">Cancellation reduces the deficit under exponential service</text>',
        '<text x="20" y="44" font-size="11" fill="#555">Goodput deficit from 60 to 240 s at depth 3. Counts show runs with no recovery.</text>',
    ]

    # Grid lines
    for pct in (0, 25, 50, 75, 100):
        gx = x0 + (pct / 100.0) * bar_w
        out.append(f'<line x1="{gx:.1f}" y1="{y0 - 8}" x2="{gx:.1f}" y2="{y0 + len(rows)*dy + 2}" stroke="#ececec" stroke-width="1"/>')
        out.append(f'<text x="{gx:.1f}" y="{y0 + len(rows)*dy + 18}" text-anchor="middle" font-size="10.5" fill="#666">{pct}%</text>')

    # Nominal shortfall line
    out.append(f'<line x1="{benchmark_x:.1f}" y1="{y0 - 12}" x2="{benchmark_x:.1f}" y2="{y0 + len(rows)*dy + 2}" stroke="#555" stroke-width="1" stroke-dasharray="4,3"/>')
    out.append(f'<text x="{benchmark_x + 4:.1f}" y="{y0 - 14}" font-size="10" fill="#444">nominal shortfall 2.8%</text>')

    for idx, (label, lost, stuck, n, is_blue) in enumerate(rows):
        y = y0 + idx * dy
        w = max(1.5, (lost / 100.0) * bar_w)
        fill = "#2d74b3" if is_blue else "#c9cbc2"
        out.append(f'<text x="{x0 - 10}" y="{y + 13}" text-anchor="end" font-size="11" fill="#222">{esc(label)}</text>')
        out.append(f'<rect x="{x0}" y="{y + 1}" width="{w:.1f}" height="17" rx="1.5" fill="{fill}"/>')
        txt = f"{lost:.1f}% ({stuck}/{n})"
        if lost > 70:
            out.append(f'<text x="{x0 + w - 6:.1f}" y="{y + 13}" text-anchor="end" font-size="10.5" fill="#222">{esc(txt)}</text>')
        else:
            out.append(f'<text x="{x0 + w + 6:.1f}" y="{y + 13}" font-size="10.5" fill="#333">{esc(txt)}</text>')

    out.append(f'<text x="20" y="{H - 22}" font-size="10" fill="#666">Blue bars include cancellation of work in service at every tier.</text>')
    out.append(f'<text x="20" y="{H - 8}" font-size="10" fill="#666">No retries and Retry budget come from experiment E1 with the same seeds.</text>')
    out.append("</svg>")
    (FIG_DIR / "fig1_cancellation.svg").write_text("\n".join(out))


def make_fig2(compare_rows, stats_v2):
    """Figure 2: Stability phase diagram (E4 Full jitter, depth 1-4 x utilization 0.3-0.9)."""
    cells = {}
    for r in compare_rows:
        if r["kind"] == "E4" and r["policy"] == "Full jitter":
            rho = round(r["lam"] / 200.0, 1)
            cells[(r["depth"], rho)] = r

    rhos = [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]
    depths = [4, 3, 2, 1]
    letter_map = {
        "healthy": "H",
        "transient": "H",
        "metastable (finite lifetime)": "F",
        "metastable": "M",
        "overloaded": "O",
    }

    W, H = 740, 340
    x0, y0 = 90, 74
    cw, ch, gap = 64, 48, 6

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="26" font-size="14" font-weight="700" fill="#1a1a1a">The model matches 25 of 28 simulated stability regions</text>',
        '<text x="20" y="44" font-size="11" fill="#555">Full jitter, A = 4 at every layer. Counts give no recovery among runs with healthy baselines. Letters show model predictions.</text>',
        '<text x="20" y="66" font-size="10.5" fill="#555">call-graph depth</text>',
    ]

    for ri, d in enumerate(depths):
        y = y0 + ri * (ch + gap)
        out.append(f'<text x="{x0 - 14}" y="{y + ch/2 + 4:.1f}" text-anchor="end" font-size="11.5" font-weight="600" fill="#333">{d}</text>')
        for ci, rho in enumerate(rhos):
            x = x0 + ci * (cw + gap)
            r = cells[(d, rho)]
            risk = stats_v2["E4"][json.dumps(["Full jitter", r["lam"], d])]["recovery"]
            meta, n = risk["censored"], risk["at_risk"]
            label = f"{meta}/{n}" if n else "0 eligible"
            pre = r["sim"] == "overloaded"
            if pre:
                bg = "#dcdfd7"
                fg = "#222"
            elif meta == 0:
                bg = "#f7f7f4"
                fg = "#555"
            elif meta < n:
                bg = "#e88c86"
                fg = "#1a1a1a"
            else:
                bg = "#d4645e"
                fg = "#1a1a1a"
            stroke = "#222" if not r["agree"] else "#d4d4cc"
            dash = ' stroke-dasharray="4,2" stroke-width="1.6"' if not r["agree"] else ' stroke-width="1"'
            out.append(f'<rect x="{x}" y="{y}" width="{cw}" height="{ch}" rx="4" fill="{bg}" stroke="{stroke}"{dash}/>')
            weight = "700" if (meta > 0 or pre) else "400"
            out.append(f'<text x="{x + cw/2:.1f}" y="{y + 20}" text-anchor="middle" font-size="11.5" font-weight="{weight}" fill="{fg}">{label}</text>')
            out.append(f'<text x="{x + cw/2:.1f}" y="{y + 37}" text-anchor="middle" font-size="11" fill="{fg}">{letter_map[r["model"]]}</text>')

    for ci, rho in enumerate(rhos):
        x = x0 + ci * (cw + gap) + cw / 2
        out.append(f'<text x="{x:.1f}" y="{y0 + 4*(ch + gap) + 14}" text-anchor="middle" font-size="11" fill="#444">{rho:.1f}</text>')
    out.append(f'<text x="{x0 + 3.5*(cw + gap):.1f}" y="{y0 + 4*(ch + gap) + 34}" text-anchor="middle" font-size="11" fill="#555">leaf utilization before the trigger (&#961; = &#955; / &#956;)</text>')

    # Legend
    lx = x0 + 7 * (cw + gap) + 16
    legend = [
        ("H", "healthy"),
        ("F", "finite life"),
        ("M", "no recovery"),
        ("O", "no healthy state"),
    ]
    for i, (k, desc) in enumerate(legend):
        out.append(f'<text x="{lx}" y="{y0 + 14 + i*18}" font-size="10.5" fill="#444"><tspan font-weight="600">{k}</tspan> {desc}</text>')
    ly = y0 + 96
    out.append(f'<rect x="{lx}" y="{ly}" width="22" height="14" rx="3" fill="#fff" stroke="#222" stroke-dasharray="4,2" stroke-width="1.4"/>')
    out.append(f'<text x="{lx + 28}" y="{ly + 11}" font-size="10.5" fill="#444">model wrong</text>')
    out.append(f'<rect x="{lx}" y="{ly + 24}" width="22" height="14" rx="3" fill="#dcdfd7" stroke="#c0c3ba"/>')
    out.append(f'<text x="{lx + 28}" y="{ly + 32}" font-size="10.5" fill="#444">below 95%</text>')
    out.append(f'<text x="{lx + 28}" y="{ly + 45}" font-size="10.5" fill="#444">before trigger</text>')
    out.append("</svg>")
    (FIG_DIR / "fig2_phase_diagram.svg").write_text("\n".join(out))


def make_fig3(stats_v2):
    """Figure 3: Recovery times at depth 1 (E1, 30 runs per policy)."""
    e1 = stats_v2["E1"]
    policies = [
        ("Retry budget", "Retry budget", "#b5b7ae"),
        ("Naive", "Naïve", "#b5b7ae"),
        ("Full jitter", "Full jitter", "#b5b7ae"),
        ("Exp. backoff", "Exp. backoff", "#b5b7ae"),
        ("Circuit breaker", "Circuit breaker", "#b5b7ae"),
        ("Adaptive throttling", "Adaptive throttling", "#2d74b3"),
    ]
    W, H = 740, 320
    x0, x1_px = 160, 700
    y0, dy = 74, 34
    max_s = 110.0

    def sx(sec):
        return x0 + (sec / max_s) * (x1_px - x0)

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="26" font-size="14" font-weight="700" fill="#1a1a1a">Adaptive throttling&#8217;s 2-minute memory holds recovery back by 100 s</text>',
        '<text x="20" y="44" font-size="11" fill="#555">Seconds from capacity restoration to recovery, depth 1, 30 runs per policy; dot area = number of runs, bar = median</text>',
    ]
    for tick in (0, 10, 20, 30, 60, 90, 110):
        tx = sx(tick)
        out.append(f'<line x1="{tx:.1f}" y1="{y0 - 12}" x2="{tx:.1f}" y2="{y0 + len(policies)*dy - 14}" stroke="#ececec" stroke-width="1"/>')
        out.append(f'<text x="{tx:.1f}" y="{y0 + len(policies)*dy + 2}" text-anchor="middle" font-size="10.5" fill="#555">{tick} s</text>')

    for idx, (pol, label, col) in enumerate(policies):
        y = y0 + idx * dy
        s = e1[json.dumps([pol, 1])]
        out.append(f'<text x="{x0 - 12}" y="{y + 4}" text-anchor="end" font-size="11" fill="#222">{esc(label)}</text>')
        counts = Counter(s["rec_all"])
        for val, cnt in sorted(counts.items()):
            r = 2.6 * math.sqrt(cnt)
            out.append(f'<circle cx="{sx(val):.1f}" cy="{y}" r="{r:.1f}" fill="{col}" fill-opacity="0.72"/>')
        med = s["rec_med"]
        mx = sx(med)
        out.append(f'<line x1="{mx:.1f}" y1="{y - 11}" x2="{mx:.1f}" y2="{y + 11}" stroke="#1a1a1a" stroke-width="1.8"/>')

    out.append(f'<text x="20" y="{H - 12}" font-size="10" fill="#666">At depth 3, none of the 30 runs with adaptive throttling recovered.</text>')
    out.append("</svg>")
    (FIG_DIR / "fig3_recovery_times.svg").write_text("\n".join(out))


def make_fig4(raw_v2):
    """Figure 4: Depth-1 recovery conditional on a healthy baseline (E7, 160 runs, log scale)."""
    by_lam = defaultdict(list)
    for r in raw_v2:
        if r["exp"] == "E7":
            by_lam[int(round(r["lam"]))].append(r)

    lams = sorted(by_lam.keys())
    W, H = 740, 340
    x0, x1_px = 90, 690
    y_top, y_bot = 68, 224

    def sy(sec):
        return y_bot - math.log1p(sec) / math.log1p(500) * (y_bot - y_top)

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="26" font-size="14" font-weight="700" fill="#1a1a1a">At depth 1, fewer runs start healthy as load rises</text>',
        '<text x="20" y="44" font-size="11" fill="#555">Time to first recovery among runs with a healthy baseline (median and interquartile range, log scale in 1 + seconds)</text>',
    ]
    for tick in (0, 1, 10, 100, 500):
        ty = sy(tick)
        out.append(f'<line x1="{x0}" y1="{ty:.1f}" x2="{x1_px}" y2="{ty:.1f}" stroke="#ececec" stroke-width="1"/>')
        out.append(f'<text x="{x0 - 10}" y="{ty + 4:.1f}" text-anchor="end" font-size="10.5" fill="#555">{tick} s</text>')

    y500 = sy(500.0)
    out.append(f'<line x1="{x0}" y1="{y500:.1f}" x2="{x1_px}" y2="{y500:.1f}" stroke="#888" stroke-width="1" stroke-dasharray="4,3"/>')
    out.append(f'<text x="{x0 + 4}" y="{y500 - 5:.1f}" font-size="10" fill="#555">end of observation window (500 s)</text>')

    step = (x1_px - x0 - 60) / (len(lams) - 1)
    out.append(f'<text x="{x0 - 20}" y="{y_bot + 26}" font-size="10.5" fill="#555">&#961;</text>')
    out.append(f'<text x="20" y="{y_bot + 44}" font-size="10.5" fill="#555">eligible n</text>')

    for idx, lam in enumerate(lams):
        x = x0 + 30 + idx * step
        km = recovery_times(by_lam[lam])
        q25, med, q75 = km["q25"], km["median"], km["q75"]
        if med is not None:
            y25, ym = sy(q25), sy(med)
            y75 = sy(km["cutoff_s"] if q75 is None else q75)
            out.append(f'<line x1="{x:.1f}" y1="{y25:.1f}" x2="{x:.1f}" y2="{y75:.1f}" stroke="#2d74b3" stroke-width="2"/>')
            out.append(f'<circle cx="{x:.1f}" cy="{ym:.1f}" r="4.5" fill="#2d74b3"/>')
            out.append(f'<text x="{x + 8:.1f}" y="{ym + 4:.1f}" font-size="10.5" fill="#222">{med}</text>')
        else:
            label = "No baseline" if not km["at_risk"] else "Unreached"
            out.append(f'<text x="{x:.1f}" y="150" text-anchor="middle" font-size="10" fill="#666">{label}</text>')
        out.append(f'<text x="{x:.1f}" y="{y_bot + 26}" text-anchor="middle" font-size="10.5" fill="#333">{lam/200:.2f}</text>')
        out.append(f'<text x="{x:.1f}" y="{y_bot + 44}" text-anchor="middle" font-size="10.5" fill="#555">{km["at_risk"]}</text>')

    out.append(f'<text x="20" y="{H - 26}" font-size="10" fill="#666">Each load has 20 runs. Only those at or above 95% before the trigger enter the recovery analysis.</text>')
    out.append(f'<text x="20" y="{H - 12}" font-size="10" fill="#666">At &#961; = 0.90 all 20 runs were below threshold before the trigger.</text>')
    out.append("</svg>")
    (FIG_DIR / "fig4_depth1_lifetime.svg").write_text("\n".join(out))


def make_fig5(stats_v3):
    """Figure 5: Partial mid-tier context drop (X6) and service-time distribution robustness (X7)."""
    def find_x6(exp, pol, ign, drp):
        for _, d in stats_v3.items():
            k = d["key"]
            if (k.get("exp") == exp and k.get("policy") == pol
                    and k.get("cancel_ignore_tiers") == ign
                    and k.get("deadline_drop_tiers") == drp):
                return d
        raise KeyError((exp, pol, ign, drp))

    def find_x7(dist, pol, qdisc=None):
        for _, d in stats_v3.items():
            k = d["key"]
            if (k.get("exp") == "X7" and k.get("leaf_dist") == dist
                    and k.get("policy") == pol and k.get("qdisc_mid") == qdisc
                    and k.get("over") is None):
                return d
        raise KeyError((dist, pol, qdisc))

    # Left panel: X6 depth-3 lost % at rho=0.6
    x6_rows = [
        ("Cancel only, tier 1 ignores", find_x6("X6", "Cancellation", [1], None)),
        ("DL+cancel, tier 1 drops ctx", find_x6("X6", "Deadlines + cancellation", [1], [1])),
        ("DL+cancel, tier 2 drops ctx", find_x6("X6", "Deadlines + cancellation", [2], [2])),
        ("DL+cancel, mid ignores only", find_x6("X6", "Deadlines + cancellation", [1, 2], None)),
        ("DL+cancel+budget, both drop", find_x6("X6", "Deadlines + cancellation + budget", [1, 2], [1, 2])),
    ]

    # Right panel: X7 depth-3 lost % for det vs bimodal
    x7_rows = [
        ("Full jitter (det)", find_x7("det", "Full jitter")),
        ("DL+cancel (fixed, fresh timeout)", find_x7("det", "Deadlines + cancellation")),
        ("DL+cancel+budget (det)", find_x7("det", "Deadlines + cancellation + budget")),
        ("Adaptive LIFO (det)", find_x7("det", "Full jitter", "lifo")),
        ("Circuit breaker (bimodal)", find_x7("bimodal", "Circuit breaker")),
        ("Retry budget (bimodal)", find_x7("bimodal", "Retry budget")),
        ("AIMD limit (bimodal)", find_x7("bimodal", "AIMD limit")),
        ("DL+cancel+budget (bimodal)", find_x7("bimodal", "Deadlines + cancellation + budget")),
    ]

    W, H = 760, 470
    x0, x1_px = 240, 670
    bw = x1_px - x0

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="24" font-size="13.5" font-weight="700" fill="#1a1a1a">A. Loss of request context (X6, depth 3, &#961; = 0.6, 30 runs)</text>',
    ]
    y = 40
    for lbl, d in x6_rows:
        lost = d["lost"] * 100
        meta = d["meta"]
        col = "#d4645e" if meta > 0 else "#2d74b3"
        w = max(2.0, (lost / 100.0) * bw)
        out.append(f'<text x="{x0 - 10}" y="{y + 13}" text-anchor="end" font-size="10.5" fill="#222">{esc(lbl)}</text>')
        out.append(f'<rect x="{x0}" y="{y + 1}" width="{w:.1f}" height="16" rx="1.5" fill="{col}"/>')
        txt = f"{lost:.1f}% ({meta}/30)"
        tx = x0 + w - 6 if lost > 70 else x0 + w + 6
        anch = "end" if lost > 70 else "start"
        tcol = "#fff" if lost > 70 else "#333"
        out.append(f'<text x="{tx:.1f}" y="{y + 13}" text-anchor="{anch}" font-size="10" fill="{tcol}">{esc(txt)}</text>')
        y += 24

    y += 18
    out.append(f'<text x="20" y="{y}" font-size="13.5" font-weight="700" fill="#1a1a1a">B. Non-exponential leaf service times (X7, depth 3, &#961; = 0.6, 30 runs)</text>')
    y += 16
    for lbl, d in x7_rows:
        lost = d["lost"] * 100
        meta, pre = d["meta"], d["collapsed_before"]
        col = "#d4645e" if meta > 0 else ("#e0a040" if pre > 0 else "#2d74b3")
        w = max(2.0, (lost / 100.0) * bw)
        out.append(f'<text x="{x0 - 10}" y="{y + 13}" text-anchor="end" font-size="10.5" fill="#222">{esc(lbl)}</text>')
        out.append(f'<rect x="{x0}" y="{y + 1}" width="{w:.1f}" height="16" rx="1.5" fill="{col}"/>')
        suffix = f"{meta}/{30-pre}" + (f", {pre} pre" if pre else "")
        txt = f"{lost:.1f}% ({suffix})"
        tx = x0 + w - 6 if lost > 70 else x0 + w + 6
        anch = "end" if lost > 70 else "start"
        tcol = "#fff" if lost > 70 else "#333"
        out.append(f'<text x="{tx:.1f}" y="{y + 13}" text-anchor="{anch}" font-size="10" fill="{tcol}">{esc(txt)}</text>')
        y += 24

    out.append(f'<text x="20" y="{H - 12}" font-size="10" fill="#666">Counts show no recovery among eligible runs. Amber indicates baseline failures (pre). Blue indicates all recovered.</text>')
    out.append("</svg>")
    (FIG_DIR / "fig5_x6_x7.svg").write_text("\n".join(out))


def make_fig6(go_stats, sim_matched):
    """Figure 6: Real 4-process HTTP/2 Go gRPC testbed (140 runs, 10 reps/policy) vs matched sim3."""
    order = [
        ("Full jitter", "Full jitter (every layer)"),
        ("Deadlines + cancellation, tier 2 drops ctx", "DL + cancel, tier 2 drops ctx"),
        ("Adaptive LIFO, leaf only", "Adaptive LIFO, leaf only"),
        ("Deadlines + cancellation (det)", "DL + cancel (fixed, fresh timeout)"),
        ("Deadlines + cancellation, leaf cannot abort", "DL + cancel, leaf cannot abort"),
        ("Deadlines + cancellation, leaf cannot abort, lazy leaf queue", "… same, lazy leaf queue (as sim3)"),
        ("No retries", "No retries"),
        ("Retry budget", "Retry budget (r = 0.1)"),
        ("Deadlines + cancellation + budget (det)", "DL + cancel + budget (det 50 ms)"),
        ("AIMD limit", "AIMD adaptive limit"),
        ("CoDel, every tier", "CoDel, every tier"),
        ("Adaptive LIFO, every tier", "Adaptive LIFO, every tier"),
        ("Deadlines + cancellation + budget, tier 2 drops ctx", "DL + cancel + budget, tier 2 drops ctx"),
        ("Deadlines + cancellation", "Deadlines + cancellation"),
    ]

    # sim3 already removes cancelled waiters lazily, so its leaf-cannot-abort run is the lazy variant's match
    sim_equiv = {"Deadlines + cancellation, leaf cannot abort, lazy leaf queue": "Deadlines + cancellation, leaf cannot abort"}

    x0, x1_px = 265, 680
    bw = x1_px - x0
    y0, dy = 68, 26
    W, H = 780, y0 + len(order) * dy + 60  # axis labels, then two legend lines

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="background:#fff;font-family:{FONT}">',
        '<text x="20" y="24" font-size="14" font-weight="700" fill="#1a1a1a">Go and simulator results with 50 leaf queue slots</text>',
        '<text x="20" y="42" font-size="11" fill="#555">Goodput deficit (t = 20&#8211;90 s), 120 req/s, depth 3, 10 reps/policy; bar = Go gRPC mean, diamond = matched sim3</text>',
    ]
    for pct in (0, 25, 50, 75, 100):
        gx = x0 + (pct / 100.0) * bw
        out.append(f'<line x1="{gx:.1f}" y1="{y0 - 8}" x2="{gx:.1f}" y2="{y0 + len(order)*dy + 2}" stroke="#ececec" stroke-width="1"/>')
        out.append(f'<text x="{gx:.1f}" y="{y0 + len(order)*dy + 17}" text-anchor="middle" font-size="10.5" fill="#666">{pct}%</text>')

    for idx, (pol, lbl) in enumerate(order):
        y = y0 + idx * dy
        g = go_stats[pol]
        s = sim_matched[sim_equiv.get(pol, pol)]
        lost = g["lost"] * 100
        sim_l = s["lost"] * 100
        stuck = g["stuck"]
        col = "#d4645e" if stuck >= 5 else "#2d74b3"
        w = max(2.0, (lost / 100.0) * bw)
        out.append(f'<text x="{x0 - 10}" y="{y + 13}" text-anchor="end" font-size="10.5" fill="#222">{esc(lbl)}</text>')
        out.append(f'<rect x="{x0}" y="{y + 1}" width="{w:.1f}" height="16" rx="1.5" fill="{col}" fill-opacity="0.88"/>')
        # Matched sim3 diamond marker
        sx = x0 + (sim_l / 100.0) * bw
        cy = y + 9
        out.append(f'<polygon points="{sx:.1f},{cy-4.5:.1f} {sx+4.5:.1f},{cy:.1f} {sx:.1f},{cy+4.5:.1f} {sx-4.5:.1f},{cy:.1f}" fill="#1a1a1a" stroke="#fff" stroke-width="0.9"/>')
        txt = f"{lost:.1f}% ({stuck}/10)"
        if lost > 74:
            out.append(f'<text x="{x0 + w - 8:.1f}" y="{y + 13}" text-anchor="end" font-size="10" fill="#fff">{esc(txt)}</text>')
        else:
            tx = max(x0 + w, sx) + 8
            out.append(f'<text x="{tx:.1f}" y="{y + 13}" font-size="10" fill="#333">{esc(txt)}</text>')

    out.append(f'<text x="20" y="{H - 22}" font-size="10" fill="#666">Red bars show 9 or 10 runs with no recovery. All runs recovered for blue bars. Diamonds show simulator means.</text>')
    out.append(f'<text x="20" y="{H - 8}" font-size="10" fill="#666">With eager eviction, 9/10 runs missed recovery and all 10 ended degraded. With lazy eviction, all 10 recovered and ended healthy.</text>')
    out.append("</svg>")
    (FIG_DIR / "fig6_grpc_go.svg").write_text("\n".join(out))


def make_slack_figure(sim):
    """Two time intervals, common axes within each interval, equal weight per run."""
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 780 442" width="780" height="442" style="font-family:{FONT}">',
           '<rect width="780" height="442" fill="white"/>']
    def label(x, y, text, size=12, anchor="start", color="#283849", weight=400):
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" text-anchor="{anchor}" fill="{color}" font-weight="{weight}">{esc(text)}</text>')

    arms = ("matched_fixed_fresh", "matched_fixed_shared")
    width, height = 314, 110
    for col, title in enumerate(("Fresh 750 ms per client attempt", "Shared 750 ms per request")):
        label(53+col*382, 21, title, 15, weight=700)
    for row, (phase, title) in enumerate((("trigger", "Reduced capacity   /   60–90 s"),
                                          ("restored", "After restoration   /   90–240 s"))):
        y = 79 + row*182
        series = [sim["arms"][arm]["slack"][phase] for arm in arms]
        peak = max(max(r["start_share"]) for r in series)
        scale = max(.1, math.ceil(10*peak)/10)
        for col, r in enumerate(series):
            x = 53 + col*382
            n = len(r["start_share"])
            dx = width/n
            if n*sim["bin_width_ms"] != 250:
                raise ValueError("Incorrect histogram range")
            label(x, y-35, title, 12, weight=600)
            label(x, y-14, f'{100*r["under_50_share"]:.1f}% of starts below 50 ms', 12, color="#a73a22", weight=600)
            out.append(f'<rect x="{x}" y="{y}" width="{width/5}" height="{height}" fill="#feeee7"/>')
            for tick in (0, .5, 1):
                ty = y + (1-tick)*height
                label(x-7, ty+4, f"{tick*scale*100:.0f}%", 11, "end")
                out.append(f'<line x1="{x}" x2="{x+width}" y1="{ty}" y2="{ty}" stroke="#c8d2db"/>')
            for i, share in enumerate(r["start_share"]):
                h = height * share / scale
                color = "#b3492c" if i*sim["bin_width_ms"] < 50 else "#296b94"
                out.append(f'<rect x="{x+i*dx+.4:.2f}" y="{y+height-h:.3f}" width="{dx-.8:.2f}" height="{h:.3f}" fill="{color}"/>')
            tx = x+width/5
            out.append(f'<line x1="{tx}" y1="{y}" x2="{tx}" y2="{y+height}" stroke="#8b3723" stroke-dasharray="3 2"/>')
            for tick in range(0, 251, 50):
                label(x+width*tick/250, y+height+15, tick, 11, "middle")
    label(390, 413, "Time remaining at leaf service start (ms)", 13, "middle", weight=600)
    label(390, 434, "Each bar is the mean share of starts in a 10 ms interval across 30 runs. The dashed line marks 50 ms.", 11, "middle")
    out.append("</svg>")
    (FIG_DIR / "fig7_start_slack.svg").write_text("\n".join(out))


def make_trajectory_figure(first):
    """Runs below 95% and runs without a first qualifying window, by window start after restoration."""
    panels = (("matched_fixed_shared2250", "Shared 2.25 s"), ("matched_fixed_shared3000", "Shared 3 s"),
              ("matched_fixed_fresh", "Renewed 750 ms per attempt"))
    W, H, pw, ph, top = 780, 330, 214, 170, 88
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="font-family:{FONT}">',
           f'<rect width="{W}" height="{H}" fill="white"/>']

    def label(x, y, text, size=11, anchor="start", color="#283849", weight=400):
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" text-anchor="{anchor}" fill="{color}" font-weight="{weight}">{esc(text)}</text>')

    for col, (arm, title) in enumerate(panels):
        traj, a = first["trajectories"][arm], first["arms"][arm]
        if len(traj) != 141:
            raise ValueError("Expected window starts 0-140 s")
        x0 = 44 + col*250
        med = a["recovery"]["median"]
        label(x0, 22, title, 13, weight=700)
        label(x0, 40, f'Median first window {"unreached" if med is None else f"{med} s"}', 11)
        label(x0, 55, f'Misses after it: {100*a["missed_after_own_recovery"]:.1f}%', 11)
        label(x0, 70, f'Ended below 95%: {a["end_below_95"]}/30', 11)
        px = lambda t: x0 + pw*t/140
        py = lambda n: top + ph*(1 - n/30)
        for n in (0, 10, 20, 30):
            out.append(f'<line x1="{x0}" x2="{x0+pw}" y1="{py(n)}" y2="{py(n)}" stroke="#d6dde3"/>')
            label(x0-6, py(n)+4, n, 10, "end")
        for t in (0, 35, 70, 105, 140):
            label(px(t), top+ph+15, t, 10, "middle")
        # Shaded gap: runs that already had a qualifying window yet fall below 95% in this one.
        poly = [f"{px(t):.1f},{py(b):.1f}" for t, (b, _) in enumerate(traj)]
        poly += [f"{px(t):.1f},{py(u):.1f}" for t, (_, u) in reversed(list(enumerate(traj)))]
        out.append(f'<polygon points="{" ".join(poly)}" fill="#f2c9b8" opacity=".75"/>')
        for i, (color, dash) in enumerate((("#b24319", ""), ("#12606b", ' stroke-dasharray="5 3"'))):
            pts = " ".join(f"{px(t):.1f},{py(v[i]):.1f}" for t, v in enumerate(traj))
            out.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="2"{dash}/>')
    label(W/2, top+ph+33, "Start of 10 s window, seconds after capacity returned", 12, "middle", weight=600)
    out.append(f'<text transform="translate(14 {top+ph/2}) rotate(-90)" font-size="11" text-anchor="middle" fill="#283849">Runs of 30</text>')
    ky = H - 22
    out.append(f'<line x1="120" x2="150" y1="{ky-4}" y2="{ky-4}" stroke="#b24319" stroke-width="2"/>')
    label(156, ky, "Below 95% in this window", 11)
    out.append(f'<line x1="330" x2="360" y1="{ky-4}" y2="{ky-4}" stroke="#12606b" stroke-width="2" stroke-dasharray="5 3"/>')
    label(366, ky, "No qualifying window yet", 11)
    out.append(f'<rect x="540" y="{ky-10}" width="22" height="10" fill="#f2c9b8"/>')
    label(568, ky, "Recovered once, below 95% again", 11)
    out.append("</svg>")
    (FIG_DIR / "fig8_trajectories.svg").write_text("\n".join(out))


def main():
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    stats_v2 = json.load(open(DATA_DIR / "stats_v2.json"))
    stats_v3 = json.load(open(DATA_DIR / "stats_v3.json"))
    compare_rows = json.load(open(DATA_DIR / "compare.json"))
    raw_v2 = [json.loads(l) for l in open(DATA_DIR / "results_v2.jsonl")]

    make_fig1(stats_v2, stats_v3)
    make_fig2(compare_rows, stats_v2)
    make_fig3(stats_v2)
    make_fig4(raw_v2)
    make_fig5(stats_v3)
    if (DATA_DIR / "stats_tb_go.json").exists():
        make_fig6(json.load(open(DATA_DIR / "stats_tb_go.json")),
                  json.load(open(DATA_DIR / "sim3_matched_go.json")))
    if (DATA_DIR / "stats_followup.json").exists():
        make_slack_figure(json.loads((DATA_DIR / "stats_followup.json").read_text())["simulation"])
    if (DATA_DIR / "stats_first_recovery.json").exists():
        make_trajectory_figure(json.loads((DATA_DIR / "stats_first_recovery.json").read_text()))
    print("Generated SVG figures in", FIG_DIR)
    if shutil.which("rsvg-convert"):
        paper_figures = PAPER_DIR / "figures"
        paper_figures.mkdir(parents=True, exist_ok=True)
        formats = subprocess.check_output(["rsvg-convert", "--help"], text=True)
        pdf_format = "pdf1.5" if "pdf1.5" in formats else "pdf"
        for svg in sorted(FIG_DIR.glob("fig*.svg")):
            subprocess.run(["rsvg-convert", "-f", pdf_format, "-o", str(svg.with_suffix(".pdf")), str(svg)], check=True)
            shutil.copyfile(svg.with_suffix(".pdf"), paper_figures / svg.with_suffix(".pdf").name)
        print("Converted them to PDF for paper/main.tex")
    else:
        print("rsvg-convert not found (brew install librsvg): PDFs for paper/main.tex not updated")


if __name__ == "__main__":
    main()
