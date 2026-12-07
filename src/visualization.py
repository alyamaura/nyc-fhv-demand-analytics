"""Visualisasi dari tabel agregat KECIL (pandas) -> ``outputs/figures``. Backend matplotlib non-interaktif."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from src.utils import output_dir  # noqa: E402


def _save(fig, cfg: Dict[str, Any], name: str) -> Path:
    if cfg.get("profile") == "sample":
        fig.text(0.5, 0.5, "DATA SINTETIS", fontsize=34, color="red", alpha=0.18,
                 ha="center", va="center", rotation=25)
    path = output_dir(cfg, "figures") / f"{name}.png"
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)
    return path


def barh(pdf, label: str, value: str, title: str, name: str, cfg: Dict[str, Any], xlabel: str = "") -> Path:
    d = pdf.iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, max(4, 0.32 * len(d))))
    ax.barh(d[label].astype(str), d[value], color="#2b6cb0")
    ax.set_title(title); ax.set_xlabel(xlabel or value)
    return _save(fig, cfg, name)


def heatmap(pivot, title: str, name: str, cfg: Dict[str, Any], xlabel: str = "", ylabel: str = "") -> Path:
    fig, ax = plt.subplots(figsize=(8, 7))
    im = ax.imshow(pivot.values, aspect="auto", cmap="YlOrRd")
    ax.set_xticks(range(pivot.shape[1])); ax.set_xticklabels(pivot.columns)
    ax.set_yticks(range(pivot.shape[0])); ax.set_yticklabels(pivot.index)
    ax.set_title(title); ax.set_xlabel(xlabel); ax.set_ylabel(ylabel)
    fig.colorbar(im, ax=ax, label="jumlah perjalanan")
    return _save(fig, cfg, name)


def lines(pdf, x: str, ys: List[str], title: str, name: str, cfg: Dict[str, Any],
          ylabel: str = "", labels: Optional[List[str]] = None) -> Path:
    fig, ax = plt.subplots(figsize=(9, 4.5))
    for i, y in enumerate(ys):
        ax.plot(pdf[x], pdf[y], marker="o" if len(pdf) <= 30 else None, label=(labels or ys)[i])
    ax.set_title(title); ax.set_xlabel(x); ax.set_ylabel(ylabel or "nilai"); ax.legend(); ax.grid(alpha=.3)
    if len(pdf) > 30:
        fig.autofmt_xdate()
    return _save(fig, cfg, name)


def grouped_bar(pdf, x: str, ys: List[str], title: str, name: str, cfg: Dict[str, Any], ylabel: str = "") -> Path:
    fig, ax = plt.subplots(figsize=(9, 4.5))
    w = 0.8 / len(ys)
    idx = np.arange(len(pdf))
    for i, y in enumerate(ys):
        ax.bar(idx + i * w, pdf[y], width=w, label=y)
    ax.set_xticks(idx + w * (len(ys) - 1) / 2); ax.set_xticklabels(pdf[x].astype(str), rotation=30, ha="right")
    ax.set_title(title); ax.set_ylabel(ylabel); ax.legend()
    return _save(fig, cfg, name)


def scatter_groups(pdf, x: str, y: str, group: str, title: str, name: str, cfg: Dict[str, Any],
                   annotate: Optional[str] = None) -> Path:
    fig, ax = plt.subplots(figsize=(8, 6))
    for g, sub in pdf.groupby(group):
        ax.scatter(sub[x], sub[y], label=f"cluster {g}", s=28, alpha=.8)
    if annotate:
        top = pdf.nlargest(8, annotate) if annotate in pdf else pdf.head(0)
        for _, r in top.iterrows():
            ax.annotate(str(r.get("label", "")), (r[x], r[y]), fontsize=7)
    ax.set_title(title); ax.set_xlabel(x); ax.set_ylabel(y); ax.legend(); ax.grid(alpha=.3)
    return _save(fig, cfg, name)


def pred_vs_actual(pdf, actual: str, pred: str, title: str, name: str, cfg: Dict[str, Any]) -> Path:
    """Scatter prediksi vs aktual + histogram residual (dari SAMPEL kecil)."""
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    axes[0].scatter(pdf[actual], pdf[pred], s=6, alpha=.35)
    lim = [min(pdf[actual].min(), pdf[pred].min()), max(pdf[actual].max(), pdf[pred].max())]
    axes[0].plot(lim, lim, "r--", lw=1)
    axes[0].set_xlabel("aktual"); axes[0].set_ylabel("prediksi"); axes[0].set_title(title)
    axes[1].hist(pdf[actual] - pdf[pred], bins=50, color="#2b6cb0")
    axes[1].set_title("Residual (aktual - prediksi)"); axes[1].set_xlabel("residual")
    return _save(fig, cfg, name)


def elbow_silhouette(pdf, name: str, cfg: Dict[str, Any], chosen_k: Optional[int] = None) -> Path:
    fig, ax1 = plt.subplots(figsize=(8, 4.5))
    ax1.plot(pdf["k"], pdf["wssse"], "o-", color="#2b6cb0"); ax1.set_xlabel("k"); ax1.set_ylabel("WSSSE (elbow)", color="#2b6cb0")
    ax2 = ax1.twinx()
    ax2.plot(pdf["k"], pdf["silhouette"], "s--", color="#c05621"); ax2.set_ylabel("Silhouette", color="#c05621")
    if chosen_k:
        ax1.axvline(chosen_k, color="gray", ls=":")
    ax1.set_title("Pemilihan jumlah cluster (elbow & silhouette)")
    return _save(fig, cfg, name)
