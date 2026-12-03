import os
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["font.sans-serif"] = "DejaVu Sans"
plt.rcParams["axes.edgecolor"] = "#CCCCCC"
plt.rcParams["axes.linewidth"] = 0.8

out_dir = "/opt/airflow/outputs"
chart_dir = "/opt/airflow/outputs/charts"

# ==============================================================================
# VISUALISASI 1: Tren Tahunan & Bulanan Titik Panas serta FRP (2018-2026)
# ==============================================================================
df_yr = pd.read_csv(f"{out_dir}/viz1_trend_yearly.csv").sort_values("year")
monthly_path = f"{out_dir}/viz1_trend_monthly.csv"
has_monthly = os.path.exists(monthly_path)

if has_monthly:
    df_mo = pd.read_csv(monthly_path).sort_values("year_month")
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(13, 9), gridspec_kw={"height_ratios": [1.1, 1]})
else:
    fig, ax1 = plt.subplots(1, 1, figsize=(12, 5.5))

# Subplot Atas: Tren Tahunan (Bar Hotspot + Line FRP)
x = np.arange(len(df_yr))
bars = ax1.bar(x, df_yr["total_hotspot"], width=0.55, color="#E65100", alpha=0.88, label="Total Titik Panas (Hotspot)")
ax1.set_xticks(x)
ax1.set_xticklabels(df_yr["year"].astype(str), fontsize=10, fontweight="bold")
ax1.set_ylabel("Jumlah Titik Panas", color="#BF360C", fontsize=11, fontweight="bold")
ax1.tick_params(axis="y", labelcolor="#BF360C")
ax1.grid(axis="y", linestyle="--", alpha=0.4)
ax1.set_ylim(0, df_yr["total_hotspot"].max() * 1.18)

for bar in bars:
    h = bar.get_height()
    ax1.annotate(f"{int(h):,}", xy=(bar.get_x() + bar.get_width()/2, h),
                 xytext=(0, 4), textcoords="offset points", ha="center", va="bottom", fontsize=9, fontweight="bold", color="#333333")

ax1_twin = ax1.twinx()
line = ax1_twin.plot(x, df_yr["total_frp"] / 1000.0, color="#1565C0", marker="o", linewidth=2.5, markersize=7, label="Total FRP (Ribu MW)")
ax1_twin.set_ylabel("Total FRP (Ribu MW)", color="#1565C0", fontsize=11, fontweight="bold")
ax1_twin.tick_params(axis="y", labelcolor="#1565C0")
ax1_twin.set_ylim(0, (df_yr["total_frp"].max() / 1000.0) * 1.22)

lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax1_twin.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True, facecolor="white")
ax1.set_title("Tren Tahunan Titik Panas (Hotspot) & Total FRP di Wilayah Konsesi (2018–2026)", fontsize=13, fontweight="bold", pad=12)

# Subplot Bawah: Tren Bulanan
if has_monthly:
    xm = np.arange(len(df_mo))
    ax2.plot(xm, df_mo["total_hotspot"], color="#D84315", linewidth=1.8, label="Titik Panas Bulanan")
    ax2.fill_between(xm, df_mo["total_hotspot"], color="#FFAB91", alpha=0.35)
    step = max(1, len(df_mo) // 16)
    ax2.set_xticks(xm[::step])
    ax2.set_xticklabels(df_mo["year_month"].iloc[::step], rotation=45, ha="right", fontsize=8.5)
    ax2.set_ylabel("Titik Panas / Bulan", fontsize=10.5, fontweight="bold")
    ax2.grid(True, linestyle="--", alpha=0.4)
    ax2.set_title("Dinamika Musiman Bulanan Titik Panas (2018–2026)", fontsize=12, fontweight="bold", pad=10)

plt.tight_layout()
plt.savefig(f"{chart_dir}/viz1_tren_hotspot_frp.png", dpi=300)
plt.close()

# ==============================================================================
# VISUALISASI 2: Top 10 Konsesi & Perbandingan Jenis Izin (Sektor)
# ==============================================================================
df_top10 = pd.read_csv(f"{out_dir}/viz2_top10_concessions.csv").sort_values("total_hotspot", ascending=True)
df_sec = pd.read_csv(f"{out_dir}/viz2_sector_comparison.csv").sort_values("total_hotspot", ascending=False)

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15, 6.2), gridspec_kw={"width_ratios": [1.25, 1]})

# Panel Kiri: Top 10 Konsesi
labels_top10 = [f"{row['concession_id']}\n({row['concession_type']})" for _, row in df_top10.iterrows()]
colors_map = {"wood_fiber": "#2E7D32", "oil_palm": "#EF6C00", "logging": "#1565C0", "mining": "#6A1B9A"}
bar_colors = [colors_map.get(str(t).lower(), "#546E7A") for t in df_top10["concession_type"]]

bars_t10 = ax1.barh(labels_top10, df_top10["total_hotspot"], color=bar_colors, height=0.68)
ax1.set_xlabel("Total Titik Panas (2018–2026)", fontsize=10.5, fontweight="bold")
ax1.set_title("Top 10 Konsesi dengan Titik Panas Tertinggi", fontsize=12.5, fontweight="bold", pad=10)
ax1.grid(axis="x", linestyle="--", alpha=0.4)
ax1.set_xlim(0, df_top10["total_hotspot"].max() * 1.22)

for b, (_, r) in zip(bars_t10, df_top10.iterrows()):
    w = b.get_width()
    ax1.annotate(f" {int(w):,} ({r['hotspot_per_1000ha']:.1f}/1k ha)",
                 xy=(w, b.get_y() + b.get_height()/2), va="center", ha="left", fontsize=8.5, fontweight="bold")

# Panel Kanan: Perbandingan Jenis Izin (Total Hotspot vs Kepadatan per 1000 ha)
xs = np.arange(len(df_sec))
b_sec = ax2.bar(xs - 0.18, df_sec["total_hotspot"] / 1000.0, width=0.36, color="#E65100", label="Total Hotspot (Ribu)")
ax2.set_xticks(xs)
ax2.set_xticklabels(df_sec["concession_type"].astype(str), fontsize=10, fontweight="bold", rotation=15)
ax2.set_ylabel("Total Hotspot (Ribu Titik)", color="#E65100", fontsize=10.5, fontweight="bold")
ax2.grid(axis="y", linestyle="--", alpha=0.4)

ax2_t = ax2.twinx()
b_dens = ax2_t.bar(xs + 0.18, df_sec["avg_hotspot_per_1000ha"], width=0.36, color="#00838F", label="Rata-rata Kepadatan (/1.000 ha)")
ax2_t.set_ylabel("Kepadatan Hotspot / 1.000 ha", color="#00838F", fontsize=10.5, fontweight="bold")

for b in b_sec:
    h = b.get_height()
    ax2.annotate(f"{h:.1f}k", xy=(b.get_x() + b.get_width()/2, h), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5, fontweight="bold", color="#BF360C")
for b in b_dens:
    h = b.get_height()
    ax2_t.annotate(f"{h:.1f}", xy=(b.get_x() + b.get_width()/2, h), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5, fontweight="bold", color="#006064")

l1, lb1 = ax2.get_legend_handles_labels()
l2, lb2 = ax2_t.get_legend_handles_labels()
ax2.legend(l1 + l2, lb1 + lb2, loc="upper right", fontsize=8.5)
ax2.set_title("Perbandingan Total & Kepadatan Hotspot per Jenis Izin", fontsize=12.5, fontweight="bold", pad=10)

plt.tight_layout()
plt.savefig(f"{chart_dir}/viz2_top10_dan_sektor.png", dpi=300)
plt.close()

# ==============================================================================
# VISUALISASI 3: Korelasi Lag (Intensitas Api Tahun t vs Deforestasi Hansen t & t+1)
# ==============================================================================
df_lag = pd.read_csv(f"{out_dir}/viz3_lag_correlation.csv").dropna(subset=["hotspot_count_t", "forest_loss_ha_t", "forest_loss_ha_t1"])

# Kelompokkan intensitas hotspot tahun t menjadi 5 kelas risiko agar pola lag terlihat jelas
bins = [0, 1, 5, 15, 50, np.inf]
labels_bin = ["1 Titik\n(Rendah)", "2–5 Titik\n(Sedang)", "6–15 Titik\n(Tinggi)", "16–50 Titik\n(Sangat Tinggi)", ">50 Titik\n(Ekstrem)"]
df_lag["kelas_api"] = pd.cut(df_lag["hotspot_count_t"], bins=bins, labels=labels_bin)

grp = df_lag.groupby("kelas_api", observed=False).agg(
    mean_loss_t=("forest_loss_ha_t", "mean"),
    mean_loss_t1=("forest_loss_ha_t1", "mean"),
    jumlah_sel=("h3_r7", "count")
).reset_index()

corr_t = df_lag["hotspot_count_t"].corr(df_lag["forest_loss_ha_t"])
corr_t1 = df_lag["hotspot_count_t"].corr(df_lag["forest_loss_ha_t1"])

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.8))

# Panel Kiri: Rata-rata Luas Deforestasi Tahun t vs Tahun t+1 per Tingkat Intensitas Api
xl = np.arange(len(grp))
bt = ax1.bar(xl - 0.18, grp["mean_loss_t"], width=0.36, color="#D84315", label="Kehilangan Hutan Tahun t (Tahun Kebakaran)")
bt1 = ax1.bar(xl + 0.18, grp["mean_loss_t1"], width=0.36, color="#FFA000", label="Kehilangan Hutan Tahun t+1 (Efek Lag 1 Tahun)")

ax1.set_xticks(xl)
ax1.set_xticklabels(grp["kelas_api"], fontsize=9.5, fontweight="bold")
ax1.set_ylabel("Rata-rata Kehilangan Tutupan Pohon / Sel H3 (ha)", fontsize=10.5, fontweight="bold")
ax1.set_title("Dampak Intensitas Titik Api (Tahun t) terhadap Deforestasi t vs t+1", fontsize=11.5, fontweight="bold", pad=10)
ax1.grid(axis="y", linestyle="--", alpha=0.4)
ax1.set_ylim(0, max(grp["mean_loss_t"].max(), grp["mean_loss_t1"].max()) * 1.22)
ax1.legend(loc="upper left", fontsize=9)

for b in bt:
    h = b.get_height()
    ax1.annotate(f"{h:.1f} ha", xy=(b.get_x() + b.get_width()/2, h), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5, fontweight="bold", color="#BF360C")
for b in bt1:
    h = b.get_height()
    ax1.annotate(f"{h:.1f} ha", xy=(b.get_x() + b.get_width()/2, h), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5, fontweight="bold", color="#E65100")

# Panel Kanan: Tren Tahunan Total Deforestasi Tahun t vs Tahun t+1 (2018-2024)
yr_lag = df_lag.groupby("year").agg(
    loss_t=("forest_loss_ha_t", "sum"),
    loss_t1=("forest_loss_ha_t1", "sum"),
    hotspots=("hotspot_count_t", "sum")
).reset_index()

xy = np.arange(len(yr_lag))
ax2.plot(xy, yr_lag["loss_t"] / 1000.0, marker="o", linewidth=2.5, color="#C62828", label="Total Forest Loss Tahun t (Ribu ha)")
ax2.plot(xy, yr_lag["loss_t1"] / 1000.0, marker="s", linewidth=2.5, linestyle="--", color="#EF6C00", label="Total Forest Loss Tahun t+1 (Ribu ha)")
ax2.set_xticks(xy)
ax2.set_xticklabels(yr_lag["year"].astype(str), fontsize=10, fontweight="bold")
ax2.set_ylabel("Total Kehilangan Hutan Hansen (Ribu ha)", fontsize=10.5, fontweight="bold")
ax2.set_title(f"Perbandingan Kehilangan Hutan Tahun t vs t+1 (r_t={corr_t:.2f}, r_t+1={corr_t1:.2f})", fontsize=11.5, fontweight="bold", pad=10)
ax2.grid(True, linestyle="--", alpha=0.4)
ax2.legend(loc="upper right", fontsize=9)

plt.tight_layout()
plt.savefig(f"{chart_dir}/viz3_korelasi_lag_hansen.png", dpi=300)
plt.close()

print("BERHASIL! 3 Grafik PNG resolusi tinggi tersimpan di outputs/charts/")