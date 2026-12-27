# Interfaces internas

Acuerdos técnicos entre las piezas del repositorio:
- el sistema (`src/dvs/`);
- el cliente y el SDK (`src/dvs/client/`);
- los tests de contrato (`tests/contract/`);
- el despliegue (`deploy/ray/` en la Fase 1, `deploy/native/` en la Fase 2);
- los experimentos (`experiments/`).

La interfaz **externa** es el contrato ([`fase1_ray/01_contrato_api.md`](fase1_ray/01_contrato_api.md)),
el mismo en las dos fases. Esto describe lo que hay alrededor: claves de prueba, arranque, ganchos
de fallos, formatos de datos, logs, métricas y estructura de las ejecuciones.

Las secciones 1 a 9 nacieron con la Fase 1. Las de la API (§1), los tests de contrato (§2), el
dataset (§5) y las historias del cliente (§6) valen igual para la Fase 2. Las secciones 10 a 15
describen lo propio de la Fase 2 (sistema nativo, sin Ray).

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

## 10. Fase 2: topología, nombres y datos

| Pieza | Valor |
|---|---|
| Nodos | 5: `n1`..`n5`, un contenedor por nodo con dos procesos, `storage` y `gateway` |
| Shards | `cluster.num_shards` (8 en `deploy/native/config.native.yaml`). Cada nodo aloja una réplica de cada shard: RF = 5, un grupo Raft por shard |
| Identificadores | `replica_id = "s{shard}/{node_id}"` (p. ej. `s3/n2`). `node_id` es estable; `incarnation` es un UUID nuevo en cada arranque del proceso storage |
| Posiciones | `seq` (el token del contrato) = índice del log de Raft; `commit_seq` = índice confirmado; `applied_seq` = último aplicado |
| Descubrimiento | Estático: la sección `nodes` del YAML lista los 5 nodos con sus direcciones; no hay gossip ni registro |
| Direcciones | Red `dvs` del Compose con subred `172.30.207.0/24` (cambiable con `DVS_NET`), IP fija por nodo (`.11`..`.15`) y los 5 nombres en `/etc/hosts` de cada contenedor (`extra_hosts`): un nombre se resuelve sin el DNS de Docker, también con el nodo parado, y un nodo reiniciado conserva su IP |
| Puertos dentro del contenedor | storage gRPC `7000`, gateway HTTP `8080` |
| Puertos publicados | gateways en `127.0.0.1:8081`..`8085` (`n1`..`n5`); el storage no se publica |
| Datos | Volumen por nodo en `/data`: `/data/s{shard}/raft.log` y `hardstate.json` (sin snapshots: el log no se compacta) |
| Proyecto Compose | `dvs-f2`; el inyector de fallos solo actúa sobre sus contenedores |

El contrato gRPC entre procesos está en `proto/dvs/v1/internal.proto`: `ShardNode` (gateway →
storage: `Write`, `Search`, `Get`, `Status`), `Raft` (storage ↔ storage: `RequestVote`,
`AppendEntries`) y `Admin` (ganchos de fallos, §12). Todos los mensajes llevan `version = 1`; los
vectores viajan como bytes float32 little-endian. Cada llamada a `Raft` y `ShardNode` lleva en sus
metadatos gRPC `dvs-to: <node_id>` (el nodo al que va dirigida): el nodo que no es ese destino
responde `FAILED_PRECONDITION` sin hacer nada y quien llama rehace su canal (antes de las IP fijas,
Docker podía dar a un contenedor reiniciado la IP vieja de otro nodo; hoy es una segunda defensa).
En `Raft` es obligatoria. Los canales llevan
keepalive HTTP/2 (ping cada 1 s, `CHANNEL_OPTIONS`) y los servidores lo admiten (`SERVER_OPTIONS`):
una conexión que una partición dejó muerta se cierra y se rehace en ~2 s.

## 11. Fase 2: arranque (Docker Compose)

| Pieza | Valor |
|---|---|
| Imagen | `python:3.12-slim` + `iproute2`, `iptables` y `procps` + el paquete del repo, **sin Ray** (`deploy/native/Dockerfile`; la construcción falla si `ray` se puede importar). Versiones exactas en `deploy/native/constraints-image.txt`. Con red lenta, `Dockerfile.offline` |
| Proceso principal | `python /workspace/deploy/native/supervisor.py`: arranca storage y gateway, escribe sus pids en `/run/dvs/{storage,gateway}.pid` y relanza el que muere |
| Storage | `python -m dvs.native.node` (`DVS_STORAGE_IMPL=real`, el valor por defecto) o el storage falso, sin Raft, `python -m tools.fake_cluster --node-id nX` (`fake`, para probar el gateway) |
| Gateway | `uvicorn dvs.api.main_native:app --host 0.0.0.0 --port 8080`. Habla con el storage de los 5 nodos, no solo con el suyo |
| Configuración | `DVS_CONFIG` = `deploy/native/config.native.yaml`, el mismo fichero en los 5 nodos; cada proceso sabe quién es por `DVS_NODE_ID` |
| Evidencia | `./runs` montado en `/runs`; `DVS_RUN_DIR=/runs/${DVS_RUN_ID:-compose}` |
| Recursos | `cap_add: [NET_ADMIN]` (`tc netem`, `iptables`); `init: true`; `restart: unless-stopped`; usuario `dvs` (uid 1000) |
| Salud del contenedor | `python -m dvs.native.probe`: el storage de ese nodo responde `Status` y su gateway responde HTTP. Solo mira su nodo |
| Salud del clúster | `GET /v1/health` → 200 si, según el último sondeo de `Status` del gateway, cada shard tiene una réplica lista; si no, 503. `deploy/native/check_cluster.py` espera a que los 5 gateways den 200 |

**Variables de entorno:**

| Variable | Quién la lee | Significado |
|---|---|---|
| `DVS_CONFIG` | storage, gateway | Ruta del YAML (obligatoria; debe tener la sección `nodes`) |
| `DVS_NODE_ID` | supervisor, storage, gateway | Nodo de este proceso (`n1`..`n5`); obligatoria para el storage |
| `DVS_RUN_DIR` | los tres procesos | Si existe, los logs JSONL van a `$DVS_RUN_DIR/logs/` |
| `DVS_DATA_DIR` | storage | Sustituye a `storage.data_dir` |
| `DVS_STORAGE_IMPL` | supervisor | `real` (por defecto) o `fake` |
| `DVS_LOG_LEVEL` | los tres procesos | Nivel de los loggers `dvs.*` (`INFO` por defecto); `DEBUG` añade `read.served` (§13). Las librerías siguen en `INFO` |
| `DVS_GATEWAY_PORT` | supervisor | Puerto del gateway dentro del contenedor (`8080`) |
| `DVS_PID_DIR` | supervisor | Carpeta de los pidfiles (`/run/dvs`) |
| `DVS_RUN_ID` | Compose y runner, en el anfitrión | Nombre de la ejecución: los logs del clúster van a `runs/<id>/logs` |
| `DVS_DOCKERFILE` | Compose | Dockerfile de la imagen (`deploy/native/Dockerfile.offline` para redes lentas) |

**Códigos de salida del storage y reacción del supervisor:**

| Código | Significado | Supervisor |
|---|---|---|
| 0 | Parado con SIGTERM / SIGINT | — (solo ocurre al parar el contenedor) |
| 2 | Configuración inválida o `DVS_NODE_ID` desconocido | No lo relanza: el contenedor queda no sano |
| 3 | Log corrupto: el nodo no arranca (una réplica vacía podría votar) | No lo relanza: el contenedor queda no sano |
| 70 | Error de disco o de `fsync` en marcha: el proceso se detiene al instante | Lo relanza, como cualquier otra caída |

Un proceso relanzado espera 0,5 s, 1 s, 2 s… hasta 5 s entre intentos, y vuelve a 0,5 s cuando
una ejecución dura 10 s. Al parar el contenedor, el supervisor envía SIGTERM a los dos procesos y
SIGKILL a los 10 s.

**Sin Docker** (desarrollo): `make run-native-fake` levanta los 5 storage falsos en un proceso y
`make run-native-local` el gateway de `n1` en `:8081`, ambos con `deploy/native/config.local.yaml`.
`make test-native` (Linux) arranca 5 procesos `python -m dvs.native.node` reales en localhost.

## 12. Fase 2: ganchos de fallos

**Dentro del nodo** (servicio gRPC `Admin`; el nodo solo lo acepta con
`fault_injection.enabled: true`). Se ejecuta en el contenedor del nodo, que es donde llega al
puerto 7000:

```
docker compose -f deploy/native/docker-compose.yml exec n2 \
  python -m dvs.native.faults delay --ms 500 [--shards 0 1] [--ops search get write append vote] [--mode async|block]
docker compose -f deploy/native/docker-compose.yml exec n2 python -m dvs.native.faults clear
```

Códigos de salida: 0 hecho, 1 rechazado por el nodo, 2 nodo inalcanzable. `Admin.DropPeers` corta
el tráfico Raft hacia otros nodos; solo lo usan los tests locales sin Docker.

**A nivel de Docker y del sistema operativo:** `python -m experiments.faults_native --run-dir
runs/<id> info|run|heal`. Un fallo se escribe `TIPO:OBJETIVO[;clave=valor]`:

| Tipo | Objetivo (parámetros) | Efecto → recuperación |
|---|---|---|
| `node-kill` | nodo | `docker kill` → `docker start`, mismo volumen |
| `node-pause` | nodo | `docker pause` → `docker unpause` |
| `proc-kill` | `nodo/storage` o `nodo/gateway` | `kill -9` por pidfile → lo relanza el supervisor |
| `proc-pause` | `nodo/storage` o `nodo/gateway` | `SIGSTOP` por pidfile (sigue vivo, con sus conexiones abiertas, pero no responde) → `SIGCONT` |
| `netem` | nodo (`delay_ms`, `loss_pct`, `scope`) | `tc netem` en `eth0` → se quita la regla. `scope=all` (por defecto) retrasa todo lo que sale del nodo; `scope=cluster`, todo menos las respuestas del gateway a los clientes (puerto TCP de origen 8080) |
| `partition` | `n1,n2\|n3,n4,n5` | iptables `DROP` entre los grupos, en los dos sentidos → se quitan las reglas |
| `native-delay` | nodo o `all` (`ms`, `shards`, `ops`, `mode`) | `Admin.InjectDelay` → `Admin.ClearFaults` |

- **Objetivo por rol:** `leader:s0` (el líder del shard 0), `follower:s0` (su primer seguidor
  listo), `leader:most` (el nodo que más shards lidera; empate, el de menor id) o `idle:1` e `idle:2`
  (el primero y el segundo de los nodos que no lideran nada), resuelto en el momento de aplicar el
  fallo. `leader:most` e `idle:N` solo eligen nodos con todas sus réplicas listas. Las listas dentro de
  un parámetro usan `+` (`shards=0+1`).
- **Tolerancia:** varios `--fault` en una orden empiezan a la vez. Más de 2 componentes caídos (un
  nodo, un proceso, o cada nodo fuera del grupo mayor de una partición) se rechazan salvo con
  `--beyond-tolerance`. `netem` y `native-delay` ralentizan, no cuentan como caídos.
- **Registro:** cada paso va a `faults.jsonl` con `ts` (pared) y `mono`. Eventos:
  `faults_started`, `fault_requested`, `fault_applied`, `fault_failed`, `fault_recovered`,
  `fault_recovery_failed`, `faults_recovered` y `faults_healed`.
- **Recuperación:** espera a que los 5 nodos estén sanos y todos los gateways vean una réplica
  lista de cada shard. `heal` limpia lo que deje un experimento interrumpido.

## 13. Fase 2: logs del servidor

- **Dónde:** JSONL en `${DVS_RUN_DIR}/logs/<componente>-<pid>.jsonl`, con componente
  `storage-nX`, `gateway-nX` o `supervisor-nX`. En el Compose, `runs/<DVS_RUN_ID>/logs/` del
  anfitrión.
- **Campos comunes:** `ts` (pared, solo para leer), `mono`, `level`, `logger`, `component`,
  `pid`, `event`, `msg`.
- **Campos según el evento:** los del storage llevan `node_id` e `incarnation`; los de una réplica
  añaden `shard`, `replica_id`, `role`, `term` y `applied_seq`. Otros: `seq`, `commit_seq`,
  `request_id`, `query_id`, `leader_hint`, `reason`, `from_index`, `exit_code`.
- **Eventos emitidos:**
  - **Storage, proceso:** `storage.started` (con `recovered_entries` y `recovery_ms`),
    `storage.stopped`, `storage.corrupt` (sale con 3), `storage.fatal` y `storage.exit` (sale
    con 70).
  - **Storage, réplica:** `replica.ready`, `replica.not_ready` (al arrancar, con
    `recovered_entries` y `torn_tail_bytes`: bytes de una escritura cortada que se descartaron), `write.committed`,
    `write.dedup_hit`, `write.timeout`, `write.leadership_lost`.
  - **Storage, Raft:** `raft.pre_vote_started`, `raft.election_started`, `raft.vote_granted`,
    `raft.leader_elected`, `raft.stepped_down` (con `reason`: `check_quorum` = líder sin mayoría,
    `higher_term` = vio un término mayor), `raft.append_rejected`, `raft.truncated` (con
    `from_index`: evidencia de que un seguidor descartó entradas no confirmadas).
  - **Storage, red entre nodos:** `raft.peer_unreachable`, `raft.peer_backlog`,
    `raft.peer_recovered`, `raft.peer_misaddressed` (la dirección de un par llegó a otro nodo: se
    rehace el canal).
  - **Storage, ganchos:** `fault.set`, `fault.cleared`.
  - **Storage, lecturas (solo con `DVS_LOG_LEVEL=DEBUG`):** `read.served`, una línea por lectura
    que llega a una réplica, con `op` (`search` o `get`), `query_id` (en `search`),
    `consistency`, `min_seq`, `applied_seq` (desde dónde respondió), `status` (`ok`,
    `not_found`, `stale`, `unserved`, `not_leader`, `overloaded`, o `abandoned` si el solicitante
    se fue), `hits` y `latency_ms`. De un filtro solo se registra que lo había. Con la carga
    normal no se activa: serían cientos de líneas por segundo.
  - **Gateway:** `gateway.ready`, `leader.changed` (shard, líder viejo y nuevo, término),
    `write.done`, `write.not_leader_retry`, `search.done`, `search.hedge`,
    `search.leader_retry`, `search.stale_redirect`, `map.refresh_failed`, `api.internal_error`.
    Los eventos de búsqueda llevan el `query_id`; `search.done` añade `consistency`, `hedges`,
    `redirects` y, por shard, la réplica que respondió (o `null`), su estado y su `applied_seq`.
  - **Supervisor:** `supervisor.started`, `supervisor.stopped`, `supervisor.config_error`,
    `process.started` (con `child_pid`), `process.restart` (con `exit_code`, `uptime_s` y
    `delay_s`), `process.given_up`, `process.error`.
- **Privacidad:** como en la Fase 1, nunca se registran claves de API ni vectores completos.

## 14. Fase 2: estado y métricas

`/v1/metrics` tiene la misma forma que en la Fase 1 (§8). `replication_lag` es el `commit_seq`
del líder del shard menos el `applied_seq` de cada réplica.

`/v1/admin/status` conserva los campos de la Fase 1 y **añade** los de Raft y la lista de nodos:

```json
{"map_version": 7,
 "nodes": [{"node_id": "n1", "pid": 0, "incarnation": "...", "reachable": true}],
 "replicas": [{"replica_id": "s0/n1", "shard": 0, "role": "leader|follower|pre_candidate|candidate",
               "ready": true, "node_id": "n1", "pid": 0, "incarnation": "...",
               "applied_seq": 0, "commit_seq": 0, "term": 3, "leader_hint": "n1",
               "last_index": 0, "elections": 0, "queue_depth": 0}]}
```

- `map_version` sube cada vez que el gateway ve cambiar el líder de un shard.
- `nodes` sale del último sondeo de `Status`; `reachable: false` si ese nodo no contestó.
- `elections` cuenta las elecciones que inició la réplica.
- `queue_depth` son los comandos en cola de la réplica.
- Una réplica que no responde aparece como `{"replica_id": ..., "shard": ..., "error": "..."}`.

## 15. Fase 2: estructura de una ejecución de experimento

`python -m experiments.runner_native` escribe lo mismo que el runner de la Fase 1 (§9), y además:

```
runs/<run_id>/
  status_before.json, status_at_fault.json, status_after.json
  client/history-loader.jsonl          # carga inicial (reintenta con el mismo request_id)
  client/history-probe-s<shard>.jsonl  # sonda de escritura por shard durante el fallo
  client/history-reads-s<shard>-<nivel>.jsonl  # sonda de lecturas (solo con --probe-reads)
  client/history-final-<n>.jsonl       # lecturas strong finales de cada id escrito
  logs/*.jsonl                         # copiados de runs/<DVS_RUN_ID>/logs al terminar
```

`run.json` añade:
- `server_run_id`, `server_logs`;
- `load`, `faults_applied`, `fault_applied_offsets_s`, `leaders_at_fault`;
- `failover` (por shard, desde que todos los fallos están aplicados);
- `ready_after_recovery`, `elections_from_status`;
- `raft_events` (eventos de Raft y de las réplicas contados en los logs del storage, con las
  renuncias por motivo);
- `history_check` (resultado del checker de historias, §6);
- `probe_reads` y, si es `true`, `reads_in_fault`: por nivel de consistencia, las lecturas por id que
  empezaron y se respondieron con el fallo activo (`answered`, `http_503`, `other` y `unmatched`, las
  respuestas cuya versión no dejó ninguna escritura confirmada), en total, en los shards que perdieron
  su líder y, en una partición, según el lado del gateway. `checked` es `false` si algún nivel se
  quedó sin respuestas donde importa: el checker no pudo juzgar nada allí. Con más de 2 nodos fuera
  (`majority: false`) solo se le exige a `eventual`: sin mayoría, `strong` no puede responder.

## 16. Fase 3: catálogo, una orden por escenario y registro

**Catálogo:** `experiments/scenarios_f3.yaml`, una entrada por ejecución. Sus campos se explican al
principio del fichero. Se comprueba entero al cargarlo, los argumentos con el parser de su propia
herramienta (`experiments/catalog_f3.py`).

```
make exp-native                          # lista las entradas
make exp-native SCENARIO=F0-prueba       # una entrada; SCENARIO=F0, todas las de ese ID del curso
make exp-native SCENARIO=F0-prueba EXP_ARGS=--rehearsal   # ensayo: sin commit previo, no archiva
make campaign-f3                         # calentamiento y todas (experiments/campaign_f3.sh)
```

`experiments/exp_native.py` hace siempre lo mismo:
1. **Se niega a empezar** si hay cambios sin commitear, si la entrada no está commiteada tal como está o
   si ya hay evidencia archivada con ese nombre (`EXP_ARGS=--replace` la sustituye).
2. **Clúster nuevo**, con volúmenes vacíos. Si los fallos piden nodos sin liderazgo (`idle:N`) y no los
   hay, levanta otro, hasta 10. Usa `Dockerfile.offline` si hay un `.venv` de Linux y el `Dockerfile`
   oficial si no; `DVS_DOCKERFILE` manda sobre las dos.
3. **Ejecuta la herramienta** (`runner_native` o `cluster_restart`), con la sonda de la minoría si se pide.
4. **Juzga si la ejecución vale**, sin repetirla nunca por su cuenta.
5. **Archiva** en `experiments/results/f3/<entrada>/`, con `record.md`. En una campaña, al final.

**Cargas** de `runner_native`, que van en `args` y se combinan entre sí y con los fallos:

| Opción | Efecto |
|---|---|
| `scenario: e1` | `queries` búsquedas y otras tantas escrituras, con clientes separados |
| `scenario: e2` | `queries` búsquedas |
| `scenario: e3` | `queries` escrituras y otras tantas lecturas por id sobre los mismos 16 ids |
| `scenario: mix` + `write-percent: P` | `queries` búsquedas y las escrituras que hagan falta para que sean el P % (1–99). Cada cliente toma la siguiente operación de una lista común |
| `scenario: read-back` + `read-after: D1,D2…` | Escribe un id y lo lee `D` ms después de confirmarse, `queries` veces por cada nivel de consistencia y retraso (F11). `clients`: 3, o un múltiplo de 3 hasta el número de shards. Sin fallos |
| `scenario: duplicate` + `resend-after: D` | `queries` escrituras, cada una entregada dos veces con el mismo `request_id` por dos gateways, la segunda `D` ms después de la primera (F9). Con 0 salen a la vez. Cada uno de los `clients` escritores son dos clientes del SDK |
| `scenario: replay` + `resend-after: D` | `queries` documentos. Un atacante captura una escritura confirmada de cada uno y la repite `D` ms después de que su dueño lo haya vuelto a cambiar (F21). Cada uno de los `clients` dueños empieza un documento cada 0,1 s |
| `intruders: true` | Durante la carga que sea, un intruso por gateway envía sin parar peticiones sin permiso: 44 casos, uno cada 50 ms (F20) |
| `scenario: load` + `clients: 1` | La carga masiva es la carga de trabajo: `vectors` vectores en lotes de `batch-size`, sin nada cargado antes. Un fallo cae en mitad de ella, `fault-after` segundos después de empezar (P6) |
| `hot-shard: N` | En `mix`, `e3` y `duplicate`: todas las escrituras de la carga van a 16 ids que viven en el shard N. En `replay`, todos los documentos viven en él |
| `filter-percent: P` | Las búsquedas llevan un filtro por `price` que cumple cerca del P % de los vectores |
| `strict-half: true` | En `e1`, `e2` y `mix`: cada cliente alterna las búsquedas que aceptan una respuesta parcial con las de todo o nada, `allow_partial=false` (P2) |
| `client-timeout: S` | Plazo de los clientes de la carga por intento (10 s si no se dice). No cambia el del cargador, las sondas ni las lecturas finales. Con 2 s o menos, el plazo de escritura del gateway, el cliente puede abandonar una escritura antes de recibir su respuesta |

`run.json` guarda `client_timeout_s`, `write_percent`, `hot_shard`, `filter_percent`, `strict_half`,
`read_after_ms` y `resend_after_ms` (`null` si no se piden) y, cuando tocan, `writes`, `filter`, `filter_passes` y
`write_conflicts`: escrituras confirmadas que empezaron con otra confirmada del mismo id en vuelo (en `e3` y
en `mix` con `hot-shard`).

Todas las cargas con búsquedas dejan en `run.json`, `answers` (`experiments/coverage.py`). El índice es
exacto, así que se sabe qué tenía que responder cada búsqueda aunque le faltaran shards: los k vectores
más cercanos de los que viven en los shards que contestaron. Se compara después de la carga, una a una.
Lo que devolvió cada búsqueda queda en `client/answers.jsonl`.
- `judged` y `wrong`, y en `why` el motivo: `results` (falta un resultado, sobra o están desordenados),
  `label` (`partial`, `coverage` y `missing_shards` no dicen lo mismo) o una respuesta parcial a quien
  pidió todo o nada. `examples` guarda hasta 5;
- `by_coverage`: por cada cobertura, `searches`, `recall` (la media de recall@k), `min`, `intact` (la
  fracción que no perdió ningún resultado) y `vectors` (la fracción de los vectores al alcance);
- `in_fault`: las búsquedas que empezaron y terminaron con el fallo activo, las que aceptan una parte
  (`tolerant`) y las de todo o nada (`strict`): cuántas acabaron completas, parciales, rechazadas con 503
  o de otra forma, en cuánto tiempo y qué shards faltaron. Las de todo o nada no cuentan para el plazo
  (G8): el SDK repite los 503, así que cada una puede ser varias peticiones;
- `before_ms`: la mediana de las búsquedas que terminaron antes de pedir el fallo;
- `unnamed`: rechazos que no dicen qué shards faltan.

`settled_s` es lo que tardaron todas las réplicas en tener los datos cargados, antes de empezar. Sin esa
espera, una búsqueda `eventual` puede leer una réplica atrasada, que no es un error. `null`: no llegaron
en 10 s.

Con fallos, `service_in_fault` cuenta por shard las escrituras y las lecturas por id que empezaron y se
respondieron con el fallo activo, las que no, y en `gap_s` el mayor tiempo sin confirmar una escritura.
`exp-native` da por incumplida la garantía si hay una búsqueda mal contestada, si sin mayoría se confirma
una escritura o contesta un `strong`, o si un shard sin fallo deja de servir porque otro está fuera.

`read-back` mide cuánto tarda un cliente en ver su propia escritura, y evita lo que cerraría antes esa
ventana. Un seguidor se entera de que una escritura está confirmada con el siguiente mensaje de su líder,
así que cada cliente tiene un shard para él solo y lee siempre en el mismo nivel (el cliente `i`, en el
shard `i`). Antes de cada escritura espera un tiempo al azar de hasta un latido, para no ir al compás de
los latidos. Deja en `run.json`, `read_back`:
- `cells`, una por nivel y retraso: `reads` (respondidas), `missed` (enseñan una versión anterior),
  `redirected` (la réplica iba por detrás del token y el gateway preguntó al líder), `failed` (sin
  respuesta) y `waited_ms`, la mediana de lo que pasó de verdad entre la confirmación y la lectura;
- `unexplained_redirects`: redirecciones de los logs de los gateways que ninguna lectura explica.

`redirected` y `unexplained_redirects` son `null` si no hay logs de los gateways.

`duplicate` deja en `run.json`, `duplicates`:
- `writes`; `both_confirmed` y `one_confirmed`, con las dos copias confirmadas o solo una; y
  `same_answer`, las que recibieron en las dos el mismo token y el mismo `created`;
- según los clientes, `overlapped` (las dos copias en vuelo a la vez, por gateways distintos) y
  `after_newer` (la segunda salió con una versión más nueva del id ya confirmada: aplicarla otra vez la
  desharía);
- según los logs del storage (`null` sin ellos), `from_table` (un líder contestó el duplicado con el
  resultado guardado, `write.dedup_hit`) y `by_new_leader` (y no era el que confirmó la escritura). Un
  duplicado que llega con la primera copia sin confirmar espera su mismo resultado y no deja línea;
- `extra_positions`: posiciones de los logs que ninguna escritura confirmada explica. Las pueden explicar
  `new_leaders` (cada líder nuevo añade su no-op) y `unanswered` (escrituras de cualquier cliente que
  nadie vio confirmadas). Si sobran más, un duplicado entró en el log: la máquina de estados tampoco lo
  aplica dos veces, pero hay que mirarlo.

`replay` deja en `run.json`, `replays`. La captura es la petición real del SDK: sus bytes, sus cabeceras y
su clave. Los guiones se turnan (`upsert`, `insert`, `update`, `delete` y un lote), y los cinco acaban en un
estado que una segunda aplicación cambiaría: una versión más nueva o un documento borrado.
- `captured`, y por tipo en `by_kind`; `abandoned`, los documentos que su dueño no pudo terminar durante el
  fallo: nadie sabe cómo deben quedar y no se atacan;
- `attacks`: cuántas repeticiones de cada tipo recibieron la respuesta esperada (`good`), otra (`wrong`,
  con `examples`) o ninguna en 15 s (`unanswered`). `identical`: los mismos bytes, y la respuesta tiene que
  ser idéntica a la primera. `altered`: otro contenido con el mismo `request_id`, 409. `read-only key` y
  `no key`: los mismos bytes con una clave que no puede escribir y sin clave, 403 y 401;
- `changed`: documentos que en las lecturas finales `strong` no están como los dejó su dueño; `unread`, sin
  esa lectura;
- `from_table` y `by_new_leader`, como en `duplicate`, para las repeticiones idénticas.

Los intrusos dejan en `run.json`, `intruders`. Escriben su propio HTTP, sin el SDK. Hay cuatro clases: sin una
clave válida (ninguna, una inventada y el `sha256` de una de verdad, que está en la configuración), con
una clave que solo lee, con la de administración y con la de escritura pidiendo el estado del clúster.
- `attempts`, `answered`, `by_status` y `no_answer` (el gateway estaba caído); `wrong`, las respuestas que no
  son exactamente el rechazo del contrato, con `examples`; `never_answered`, casos que algún gateway no
  llegó a responder en toda la ejecución;
- `in_fault` e `in_fault_gateways`: los respondidos con el fallo activo, y por cuántos gateways;
- `ms`, `in_fault_ms` y `large_ms`: cuánto tarda el rechazo; el último, con un cuerpo de 8 MB sin clave;
- `changed` y `created`: documentos ajenos que cambiaron o aparecieron, según su dueño; `unread`, los que no
  pudo releer;
- `past_the_gateway`: líneas de los logs de los servidores con el `request_id` de un intruso;
  `keys_in_logs`, con una clave en claro (no se busca la de administración: en la configuración de
  desarrollo es también el nombre de un cliente). `null` sin logs.

Los dos llevan también `extra_positions`, `new_leaders` y `unanswered`, como `duplicate`.

`load` deja en `run.json`, `load`: `loaded`, `seconds`, `vectors_per_second`, `batches` (los enviados,
reenvíos incluidos), `split_batches` (con unos elementos confirmados y otros no: un lote no es atómico),
`retried_items` e `item_errors` (por qué no se confirmaron, por código). Las sondas de escritura y de
lectura corren durante la carga, así que el failover y `reads_in_fault` se miden como en las demás.
Van en el mismo proceso que el cargador y le quitan CPU: el throughput de escritura (W6) se mide sin fallos,
que es sin sondas.

El cargador, en todas las cargas, reenvía lo que no se confirmó con el mismo `request_id`, hasta 6 veces.
Desde la Fase 3 también el lote entero que se queda sin respuesta o recibe un 429 o un 5xx: antes, eso
paraba la ejecución. `raft_events` cuenta además `raft.append_rejected`.

`run.json` añade, además:
- `host`: `acpi_interrupts` y `acpi_interrupts_per_s` (de `/sys/firmware/acpi/interrupts/sci`) y
  `kernel_warnings` con sus líneas (`journalctl -k -p warning` de la ventana). `null` es desconocido,
  no cero;
- `ready_too_early`: réplicas reiniciadas y cuántas se dieron por listas antes de aplicar su propio log;
- `stale_leader` (F10): qué costó que un gateway siguiera con el líder viejo. Sale de los logs y de las
  historias (`null` sin logs de los gateways), en todas las cargas de `runner_native`:
  - `redirected_writes` y `by_gateway`: escrituras que una réplica rechazó con `not_leader` y el gateway
    reenvió al líder que le nombró (`write.not_leader_retry`); `redirected_reads`, las `strong`;
  - `confirmed` y `elsewhere`: las que el cliente vio confirmadas por ese gateway, o por otro porque el
    segundo intento también falló. El log no dice qué escritura era: a cada reenvío se le asigna una
    distinta de las que estaban en vuelo por ese gateway hacia ese shard, y antes que nada una que
    saliera antes de que el gateway aprendiera;
  - `answer_ms`: del reenvío a la respuesta, en las `confirmed`; `sent_after_learning`, los reenvíos que
    solo explica una escritura que salió cuando su gateway ya conocía al líder nuevo. Debe ser 0: el
    primer rechazo enseña al gateway;
  - `wrong_ms`: de la elección a que lo sabe cada gateway que creía en otro líder; `corrections`, cuántas
    veces pasó, y `by_refusal`, cuántas por un rechazo. Las demás, por el sondeo;
- `campaign`: el commit que fijó la predicción, los clústeres que hicieron falta, la orden exacta y el
  juicio, en tres listas:
  - `unusable`: no prueba nada (no terminó, el checker no revisó nada, algún nivel de lectura se quedó
    sin respuestas durante el fallo o, en `read-back`, con algún retraso, es F12 y no hubo ningún
    conflicto, es F10 y ninguna escritura fue a un líder viejo, es F20 o F21 y algún ataque se quedó sin
    respuesta o sin comprobar, o en `duplicate` no se dio el caso que se
    busca: dos copias en vuelo a la vez o, con un fallo y retraso, un duplicado contestado por otro líder).
    No se archiva: se queda en `runs/`;
  - `broken`: se incumplió una garantía. En `read-back`, también que una lectura con token o `strong` no vea
    su propia escritura; en `duplicate`, que las dos copias reciban respuestas distintas; en F20 y
    F21, que un ataque reciba otra respuesta que la esperada o deje algún rastro. Se archiva, porque es
    un resultado;
  - `review`: hay que mirar el anfitrión (elecciones antes del fallo, cobertura 0 por casi todos los
    gateways lejos del fallo; en P2 y P3, búsquedas que ya tardaban 100 ms o más de mediana antes de él) o
    una condición (G8).

El código de salida es 0 solo si todas valen y ninguna incumple una garantía. Que se cumpla la
predicción lo juzga una persona, en el registro.

**Registro:** `record.md` lleva los 10 campos de la metodología. Los campos 1–7 se escriben solos; los
8–10 (resultado, conclusión e incertidumbre), a mano. `tests/unit/test_record_f3.py` falla mientras haya
evidencia archivada con un registro sin terminar.
