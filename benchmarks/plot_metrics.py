import os
import matplotlib.pyplot as plt

# Resultados reales (50,000 docs, BATCH_SIZE=250, HASH_ITERATIONS=1000)
# Reemplaza None por el elapsed_seconds del secuencial en Docker (--cpus="1.0")
T_SEQ_DOCKER = None

REPLICAS = [1, 2, 4]
T_P1 = 23.7029
T_P2 = 15.5716
T_P4_RUNS = [8.3275, 8.4599]
T_P4_AVG = sum(T_P4_RUNS) / len(T_P4_RUNS)  # 8.3937 s

TIMES = [T_P1, T_P2, T_P4_AVG]
SPEEDUPS = [T_P1 / t for t in TIMES]
EFFICIENCIES = [(s / p) * 100 for s, p in zip(SPEEDUPS, REPLICAS)]
THROUGHPUTS = [50000 / t for t in TIMES]

# Corrida con caída controlada (--grace-period=1)
T_FAULT = 8.5843
S_FAULT = T_P1 / T_FAULT
E_FAULT = (S_FAULT / 4) * 100
TH_FAULT = 50000 / T_FAULT

OUT_DIR = os.path.dirname(os.path.abspath(__file__))

# ------------------------------------------------------------------
# Figura 1: Métricas de desempeño (2x2)
# ------------------------------------------------------------------
fig, axes = plt.subplots(2, 2, figsize=(11, 7.5))
fig.suptitle(
    "Desempeño del Clúster Kubernetes (50,000 comprobantes XML/SOAP)",
    fontsize=13,
    fontweight="bold",
)

# 1. Tiempo de ejecución Tp
ax = axes[0, 0]
bars = ax.bar([str(p) for p in REPLICAS], TIMES, color=["#3b82f6", "#2563eb", "#1d4ed8"], width=0.55)
ax.scatter(["4"], [T_FAULT], color="#dc2626", zorder=5, s=65, label=f"P=4 con caída ({T_FAULT:.2f}s)")
if T_SEQ_DOCKER is not None:
    ax.axhline(T_SEQ_DOCKER, color="#6b7280", linestyle="--", linewidth=1.4, label=f"Secuencial ({T_SEQ_DOCKER:.2f}s)")
for bar, val in zip(bars, TIMES):
    ax.text(bar.get_x() + bar.get_width() / 2, val + 0.5, f"{val:.2f} s", ha="center", va="bottom", fontsize=9)
ax.set_title("Tiempo de ejecución ($T_p$)")
ax.set_xlabel("Réplicas Worker ($P$)")
ax.set_ylabel("Segundos")
ax.set_ylim(0, max(TIMES + ([T_SEQ_DOCKER] if T_SEQ_DOCKER else [])) * 1.2)
ax.grid(axis="y", linestyle=":", alpha=0.6)
ax.legend(fontsize=8)

# 2. Speedup Sp
ax = axes[0, 1]
ax.plot(REPLICAS, REPLICAS, linestyle="--", color="#9ca3af", label="Speedup ideal ($S_p = P$)")
ax.plot(REPLICAS, SPEEDUPS, marker="o", linewidth=2, color="#16a34a", label="Speedup real")
ax.scatter([4], [S_FAULT], color="#dc2626", zorder=5, s=65, label=f"P=4 con caída ({S_FAULT:.2f}x)")
for p, s in zip(REPLICAS, SPEEDUPS):
    ax.text(p, s + 0.14, f"{s:.2f}x", ha="center", fontsize=9)
ax.set_title("Speedup ($S_p = T_1 / T_p$)")
ax.set_xlabel("Réplicas Worker ($P$)")
ax.set_ylabel("Aceleración (×)")
ax.set_xticks(REPLICAS)
ax.set_ylim(0, 4.5)
ax.grid(True, linestyle=":", alpha=0.6)
ax.legend(fontsize=8)

# 3. Eficiencia Ep
ax = axes[1, 0]
bars = ax.bar([str(p) for p in REPLICAS], EFFICIENCIES, color=["#0ea5e9", "#0284c7", "#0369a1"], width=0.55)
ax.scatter(["4"], [E_FAULT], color="#dc2626", zorder=5, s=65, label=f"P=4 con caída ({E_FAULT:.1f}%)")
ax.axhline(100, color="#9ca3af", linestyle="--", linewidth=1.2)
for bar, val in zip(bars, EFFICIENCIES):
    ax.text(bar.get_x() + bar.get_width() / 2, val + 1.8, f"{val:.1f}%", ha="center", va="bottom", fontsize=9)
ax.set_title("Eficiencia paralela ($E_p = S_p / P$)")
ax.set_xlabel("Réplicas Worker ($P$)")
ax.set_ylabel("Eficiencia (%)")
ax.set_ylim(0, 118)
ax.grid(axis="y", linestyle=":", alpha=0.6)
ax.legend(fontsize=8)

# 4. Throughput
ax = axes[1, 1]
bars = ax.bar([str(p) for p in REPLICAS], THROUGHPUTS, color=["#f59e0b", "#d97706", "#b45309"], width=0.55)
ax.scatter(["4"], [TH_FAULT], color="#dc2626", zorder=5, s=65, label=f"P=4 con caída ({TH_FAULT:,.0f})")
for bar, val in zip(bars, THROUGHPUTS):
    ax.text(bar.get_x() + bar.get_width() / 2, val + 150, f"{val:,.0f}", ha="center", va="bottom", fontsize=9)
ax.set_title("Throughput")
ax.set_xlabel("Réplicas Worker ($P$)")
ax.set_ylabel("Comprobantes / segundo")
ax.set_ylim(0, max(THROUGHPUTS) * 1.2)
ax.grid(axis="y", linestyle=":", alpha=0.6)
ax.legend(fontsize=8)

fig.tight_layout(rect=[0, 0, 1, 0.94])
out1 = os.path.join(OUT_DIR, "metricas_rendimiento.png")
fig.savefig(out1, dpi=200)
print(f"Gráfica guardada: {out1}")

# ------------------------------------------------------------------
# Figura 2: Balanceo de carga normal vs caída de Pod (P=4)
# ------------------------------------------------------------------
fig2, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.2), sharey=True)
fig2.suptitle(
    "Distribución de 200 tareas entre Pods Worker (P = 4)",
    fontsize=12.5,
    fontweight="bold",
)

normal_labels = ["bf9xv", "89zg9", "wwd65", "h4vhp"]
normal_counts = [50, 51, 49, 50]
b1 = ax1.bar(normal_labels, normal_counts, color="#2563eb", width=0.55)
ax1.axhline(50, color="#6b7280", linestyle="--", linewidth=1.2, label="Reparto ideal (50)")
for bar, val in zip(b1, normal_counts):
    ax1.text(bar.get_x() + bar.get_width() / 2, val + 1, str(val), ha="center", fontsize=9)
ax1.set_title("Ejecución normal (8.33 s)")
ax1.set_ylabel("Tareas procesadas")
ax1.set_ylim(0, 62)
ax1.grid(axis="y", linestyle=":", alpha=0.6)
ax1.legend(fontsize=8)

fault_labels = ["m4sx5\n(caído)", "cp82k\n(reemplazo)", "wwd65", "zgf2r", "tkmkl"]
fault_counts = [15, 38, 48, 49, 50]
fault_colors = ["#dc2626", "#16a34a", "#2563eb", "#2563eb", "#2563eb"]
b2 = ax2.bar(fault_labels, fault_counts, color=fault_colors, width=0.58)
ax2.axhline(50, color="#6b7280", linestyle="--", linewidth=1.2, label="Referencia (50)")
for bar, val in zip(b2, fault_counts):
    ax2.text(bar.get_x() + bar.get_width() / 2, val + 1, str(val), ha="center", fontsize=9)
ax2.set_title("Con caída en caliente (8.58 s, 0 duplicados)")
ax2.grid(axis="y", linestyle=":", alpha=0.6)
ax2.legend(fontsize=8)

fig2.tight_layout(rect=[0, 0, 1, 0.92])
out2 = os.path.join(OUT_DIR, "balanceo_y_fallos.png")
fig2.savefig(out2, dpi=200)
print(f"Gráfica guardada: {out2}")