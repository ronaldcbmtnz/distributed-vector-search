# R-16 — Rendimiento del nodo en local

Resultado original de `make perf-native` ([`perf.json`](perf.json)): 5 procesos nodo reales en localhost, sin
Docker, con `fsync` y los tiempos de Raft de producción; 100 000 vectores de dimensión 128, S = 8, RF = 5,
semilla 20261216. Hecho el 2026-12-15 con el código del commit `8f208a9` (el árbol aún sin commitear).

| Cifra que cita el informe | Campo de `perf.json` | Valor |
|---|---|---|
| Escritura con 8 clientes: 984/s, p99 49 ms | `writes_8_clients.per_s`, `.p99_ms` | 984; 49,32 |
| Búsqueda dentro de una réplica: p99 11 ms | `replica_search.inside_replica.p99_ms` | 11,37 |
| Réplicas listas 2,5 s después de reiniciar, con 132 000 entradas | `recovery.restart_to_all_ready_s`, `.recovered_entries` | 2,53; 131 949 |
| Lectura del log al arrancar: 0,33 s | `recovery.load_from_disk_ms` | 333,7 |
| Memoria por nodo al final, ≈ 640 MB | `rss_mb_end` | 604–644 |
| Latidos y CPU en reposo: 320/s y ≈ 10 % por nodo | `heartbeats_per_s.cluster`, `idle.node_cpu_pct` | 320; 10,2–11,2 |
| 0 elecciones en 5 min de carga mixta con 16 clientes | `mixed_16_clients.spurious` | 0 |

**Incertidumbre.** Una ejecución, anterior a los cambios que siguieron (`dvs-to`, keepalive, calibración de
RJ-04, IP fijas). La capacidad y la recuperación se volvieron a medir después en el Compose: RJ-04
([`../rj04-calibration/`](../rj04-calibration/README.md)) y RJ-06
([`../rj05-07-summary/`](../rj05-07-summary/README.md)).
