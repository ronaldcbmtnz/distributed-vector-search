# Interfaces internas de la Fase 1

Acuerdos técnicos entre las piezas del repositorio:
- el sistema (`src/dvs/`);
- el cliente y el SDK (`src/dvs/client/`);
- los tests de contrato (`tests/contract/`);
- el despliegue (`deploy/ray/`);
- los experimentos (`experiments/`).

La interfaz **externa** es el contrato ([`fase1_ray/01_contrato_api.md`](fase1_ray/01_contrato_api.md)).
Esto describe lo que hay alrededor: claves de prueba, arranque, ganchos de fallos, formatos de
datos, logs, métricas y estructura de las ejecuciones.

## 1. API HTTP: entorno, colecciones y claves de prueba

- **Variables de entorno del cliente:**
  - `DVS_BASE_URL`: por defecto `http://localhost:8080`. Puede ser una lista separada por comas
    para el failover del SDK.
  - `DVS_API_KEY`.
- **Colecciones de prueba:** `demo` (dim 128, L2) y `demo_cos` (dim 128, coseno).
- **Claves de prueba** (solo desarrollo; la configuración guarda su sha256):

| Clave | Permisos |
|---|---|
| `dev-key-rw` | lectura y escritura en `demo` y `demo_cos` |
| `dev-key-ro` | solo lectura en `demo` |
| `dev-admin` | `/v1/admin/status` |

## 2. Qué pueden asumir los tests de contrato

- **Pueden asumir:** solo lo que dice el contrato.
- **No pueden asumir:** el número de shards ni el nombre de las réplicas.
- Los tests que necesitan fallos llevan la marca `@pytest.mark.faults` y se saltan si no se
  prepara un shard caído (`DVS_FAULTS_EXPECT_PARTIAL=1`).
- Los tests de visibilidad comprueban solo lo garantizado: RYW con token **siempre** ve la
  escritura; `eventual` **puede** no verla.
- La misma suite debe pasar sin cambios contra el stub, contra la Fase 1 y contra la Fase 2.

## 3. Arranque del sistema (Docker Compose)

| Pieza | Valor |
|---|---|
| Imagen | `rayproject/ray:2.60.1-py312-cpu` + el paquete del repo (`deploy/ray/Dockerfile`). Con red lenta, `Dockerfile.offline` ([`deploy/ray/README.md`](../deploy/ray/README.md)). Ray y Python deben coincidir con `pyproject.toml` |
| Ray head | `ray start --head --port=6379 --num-cpus=0 --dashboard-host=0.0.0.0 --ray-client-server-port=10001 --block` |
| Workers (×3) | `ray start --address=ray-head:6379 --num-cpus=8 --block` |
| Gateway | `DVS_RAY_ADDRESS=ray://ray-head:10001 uvicorn dvs.api.main_ray:app --host 0.0.0.0 --port 8080`. Es un driver por Ray Client, no un nodo Ray: el clúster tiene 4 nodos (head + 3 workers) |
| Configuración | `DVS_CONFIG` = ruta del YAML (`deploy/ray/config.ray.yaml`, montado en solo lectura) |
| Evidencia | `./runs` montado en `/runs` en todos los contenedores; `DVS_RUN_DIR=/runs/<run_id>` |
| Recursos | `shm_size: 2gb` en los contenedores Ray; `cap_add: [NET_ADMIN]` en los workers (`tc netem`); `GRPC_POLL_STRATEGY=poll` en todos |
| Salud | `GET /v1/health` → 200 cuando el gateway tiene el mapa de shards; el Compose espera a esto |

## 4. Ganchos de fallos

**Dentro de Ray** (se ejecutan desde el contenedor gateway; `delay` y `clear` exigen
`fault_injection.enabled: true`):

```
python -m dvs.ray_impl.faults info                                      # JSON: réplicas con shard, rol, node_id, pid, host
python -m dvs.ray_impl.faults delay --replica s1/r2 [...] --ms 200 --mode block|async [--ops search write replicate]
python -m dvs.ray_impl.faults clear --replica s1/r2 [...]
python -m dvs.ray_impl.faults kill  --replica s1/r2 [...] [--no-restart]
```

**A nivel de Docker y del sistema operativo**:
- `python -m experiments.faults --run-dir runs/<id> info|run`;
- tipos de fallo: `docker-kill`, `kill-pid`, `docker-pause`, `netem`, `disconnect`,
  `ray-delay` (una réplica o un shard entero) y `ray-kill-shard`.

Solo actúa sobre contenedores etiquetados del proyecto Compose `dvs-f1`. Registra cada paso en
`faults.jsonl`.

## 5. Formato del dataset

```
data/<nombre>/
  manifest.json            # {seed, n, dim, n_clusters, metric, n_queries, k_gt}
  vectors.npy              # float32 [n, dim]
  ids.txt                  # un id por línea, mismo orden que vectors.npy
  metadata.jsonl           # un objeto por línea, mismo orden
  queries.npy              # float32 [n_queries, dim]
  gt_ids.npy, gt_dist.npy  # int64 / float64 [n_queries, k_gt]: top-k exacto, sin filtro, en float64
```

- **Metadatos:** `{"cat": "c0".."c9", "price": float 0..1000, "tags": ["t0".."t19"] (1–3), "ver": int}`.
- **Distancias del ground truth:** euclídea en L2 y `1 − cos` en coseno, como el contrato;
  desempate por id.
- `data/` no se versiona: se regenera con `make data`. Los experimentos generan el suyo con la
  semilla de `run.json`.

## 6. Historias del cliente

El SDK escribe un fichero JSONL por cliente, con una línea por operación:

```json
{"client_id": "c3", "op": "upsert|insert|update|delete|get|search", "collection": "demo",
 "id": "...", "request_id": "...", "t_inv_mono": 0.0, "t_resp_mono": 0.0, "t_inv_wall": "...",
 "outcome": "ok|error|timeout", "http_status": 200, "error_code": null,
 "token": {"shard": 1, "seq": 42}, "result_summary": {...},
 "gateway": "http://10.0.0.3:8080",
 "failed_attempts": [{"gateway": "http://10.0.0.1:8080", "error": "connect_error"}]}
```

`outcome = timeout` significa **resultado desconocido**: una escritura que pudo aplicarse
(timeout, 504, o 503 o corte después de enviarla, en cualquiera de sus intentos).

`gateway` es el gateway cuya respuesta cerró la operación (`null` si el último intento no tuvo
respuesta). `failed_attempts` lista los demás intentos con su gateway y su motivo: sin respuesta
(`connect_error`, `timeout`, `connection_lost`) o una respuesta reintentable (su código de error,
p. ej. `unavailable`). Casi siempre va vacía.

Un `get` añade lo que pidió y lo que vio:
- `consistency`;
- `min_seq` (el token usado, o `null`);
- en `result_summary`, `{"seq": ..., "applied_seq": ...}`. `seq` es la posición de la escritura
  que dejó el vector, el mismo número que el token de esa escritura.

En un `batch` cada elemento es una línea `upsert`. Un elemento que falla dentro de un lote
respondido es `error` si fue rechazado, o `timeout` si su código es `unavailable` o
`deadline_exceeded`, porque pudo aplicarse.

`python -m experiments.history_checker <dir client/>` comprueba estas historias contra las
garantías del contrato.

## 7. Logs del servidor

- **Dónde:** JSONL en `${DVS_RUN_DIR}/logs/<componente>-<pid>.jsonl`. Componentes: `gateway`,
  `catalog`, `replica-sN-rI`.
- **Campos comunes:** `ts` (pared, solo para leer), `mono`, `level`, `component`, `pid`,
  `event`, `msg`.
- **Campos según el evento:** `replica_id`, `shard`, `role`, `incarnation`, `seq`, `commit_seq`,
  `request_id`, `query_id`, `partial`, `coverage`, `error`.
- **Eventos emitidos:**
  - **Gateway:** `gateway.ready`, `search.done`, `search.hedge`, `search.stale_redirect`,
    `write.done`, `map.refresh_failed`, `api.internal_error`.
  - **`Catalog`:** `catalog.ready`.
  - **Réplica:** `replica.started` (con `reconstructed`), `replica.not_ready`,
    `write.committed`, `write.applied` (debug), `write.dedup_hit`, `write.timeout`,
    `write.replicate_failed` (una vez por racha de fallos hacia un backup) y
    `write.replicate_recovered`.
- **Privacidad:** nunca se registran claves de API ni vectores completos.

## 8. Métricas y estado

```json
GET /v1/metrics   (cualquier clave válida)
{"ops": {"search": {"count": 0, "p50_ms": 0, "p95_ms": 0, "p99_ms": 0}, "write": {...}, "get": {...}},
 "shards": {"0": {"count": 0, "p50_ms": 0, "p95_ms": 0, "p99_ms": 0}},
 "counters": {"partial": 0, "admission_rejected": 0, "rate_limited": 0, "hedges": 0, "stale_redirects": 0},
 "replication_lag": {"s0/r1": 0}}

GET /v1/admin/status   (clave de administración)
{"map_version": 1,
 "replicas": [{"replica_id": "s0/r1", "shard": 0, "role": "primary|backup", "ready": true,
               "node_id": "...", "pid": 0, "incarnation": "...", "applied_seq": 0, "commit_seq": 0}]}
```

Una réplica que no responde aparece como `{"replica_id": ..., "shard": ..., "error": "..."}`.

## 9. Estructura de una ejecución de experimento

```
runs/<run_id>/                  # no se versiona; la evidencia citada se archiva en experiments/results/
  run.json                      # escenario, parámetros, semilla, commit, resultados, ventanas del fallo,
                                # deadline_check (G8) y durability_check (escrituras confirmadas)
  report.md                     # tablas generadas por el análisis
  fault_windows.json            # operaciones antes / durante / después del fallo
  faults.jsonl                  # qué fallo, a quién, cuándo (mono + pared)
  client/latencies.csv          # op, t_inv, t_resp, latency_ms, status, partial, coverage
  client/timeline.csv           # serie por segundo
  client/history-*.jsonl        # historias del SDK (y e3_observations.jsonl en E3)
  logs/*.jsonl                  # logs del servidor
  status_*.json, metrics_*.json, health_before.json
  dataset/                      # dataset generado con la semilla
```
