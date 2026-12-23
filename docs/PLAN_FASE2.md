# Plan de trabajo — Fase 2 (sistema nativo sin Ray + informe)

> Reparto de **toda la Fase 2** entre los dos integrantes, en dos líneas de trabajo que avanzan
> **sin esperar la una a la otra**. Lo que necesita las piezas de ambos va al final (§7).
>
> - **Línea R — Ronald:** consenso y nodo de almacenamiento. Todo lo que hay **debajo** del
>   transporte: Raft por shard, réplica, lecturas por nivel y proceso nodo.
> - **Línea J — Josué:** todo lo que hay **encima y alrededor**: contrato gRPC y codec,
>   persistencia en disco, gateway nativo, SDK, despliegue de 5 nodos, inyección de fallos y
>   verificación.
>
> Cada tarea se marca `[x]` al terminarla, en el mismo PR que la cierra. Calendario oficial en
> [`README.md`](README.md): **Entrega 2 (informe) el 1 ene 2027**; defensa según el calendario.

## 0. Cómo usar este plan

**Leyenda:**
- `★` = imprescindible para la defensa. Lo que no lleva ★ es lo primero que se recorta.
- `(dep: X)` = depende de otra tarea **de la misma línea**.
- `(usa: X)` = usa algo de la otra línea. Solo pasa en los casos de la §6, y está ordenado para
  que no bloquee.
- `cubre:` = requisito de la spec (`REQ-x.y`) o decisión (`Dnn`) de
  [`00_introduccion.md`](00_introduccion.md). Las specs con los `REQ-x.y` son documentos de
  trabajo del equipo, locales y no versionados; lo observable que exigen está en el contrato
  ([`fase1_ray/01_contrato_api.md`](fase1_ray/01_contrato_api.md)) y en §1 del informe.

**Definición de "hecho"** (la de la constitución del proyecto):
1. Pasan sus tests y los que ya existían (`make check`).
2. Si cambió un comportamiento, se actualiza la spec o el documento correspondiente.
3. `ruff` no da avisos.
4. Los logs del camino nuevo llevan los IDs acordados (§2, A8).
5. Está marcada aquí.
6. El PR lo revisó **el otro** integrante.

**Reglas de la fase:**
- **Ray prohibido en runtime.** Nada en `src/dvs/native/` ni en `api/main_native.py` importa
  `ray`, y un test lo comprueba (J-11). Tampoco etcd, ZooKeeper ni brokers.
- **No romper la Fase 1.** `make check` y `make test-integration` (Ray) siguen verdes: hacen
  falta para la comparación Ray/nativo de la Fase 3.
- **Contrato congelado.** [`fase1_ray/01_contrato_api.md`](fase1_ray/01_contrato_api.md) no se
  toca. Los tests de contrato pasan **sin cambios** contra la Fase 2.
- **Nunca confirmar una escritura antes de persistirla en la mayoría (3 de 5). Nunca un parcial
  sin marcar. Toda espera con timeout.**
- **Cada PR lo revisa el otro.** Los dos defienden el sistema completo, así que leer el código
  del otro también es parte del trabajo.
- **Cambiar un acuerdo (§2):** PR que toque solo ese acuerdo; se implementa cuando el otro lo
  aprueba.

### Pendientes heredados de la Fase 1

- [x] **F1-a** — Comprobar que el issue de la Entrega 1 está abierto (tema, nombres y grupos,
  enlace) y marcar la casilla que falta en [`fase1_ray/README.md`](fase1_ray/README.md).

---

## 1. Reparto en una página

| | **Línea R — Ronald** | **Línea J — Josué** |
|---|---|---|
| Qué construye | Raft por shard (elección, replicación, commit, ReadIndex), réplica de shard (Raft + `ShardCore` + dedup + lecturas por nivel), proceso nodo gRPC | Proto y codec, configuración F2, log durable con `fsync`, clúster falso, transporte gRPC, seguimiento de líderes, gateway nativo, SDK con failover, Compose de 5 nodos, inyector de fallos, checker de historias, harness F2 |
| Contra qué prueba (sin el otro) | Red simulada determinista + tienda de log en memoria + 5 nodos locales | Clúster falso (nodos gRPC en memoria, como el stub de F1) + Compose con nodos falsos |
| Hito propio | **HR**: Raft probado (invariantes verdes con muchas semillas) y 5 nodos locales que sobreviven a la caída del líder | **HJ**: contrato verde contra gateway + clúster falso, y Compose de 5 nodos con fallos dobles inyectables |
| Informe (secciones propias) | §3.3–3.5 (fichas de nodo, Raft y máquina de estados), §5.1–5.2, §6 | §1, §2, §3.1, §3.2, §3.6, §3.7 |
| Carpetas | `native/raft/`, `native/replica.py`, `native/node/`, sus tests | `proto/`, `native/{proto,codec,persistence,transport,leaders,faults}`, `api/main_native.py`, `tools/fake_cluster/`, `deploy/native/`, `experiments/`, `client/`, `tests/contract/` |

**Por qué este corte.** El coordinador de F1 (`coordinator/`) ya habla con "un shard remoto" a
través de una interfaz (`ShardTransport`). En F2 solo cambia lo que hay detrás. La frontera entre
las dos líneas es el **contrato gRPC** (A3) y la **interfaz de persistencia** (A5). Los dos están
escritos aquí, en el plan, así que ninguno espera a que el otro los defina:
- Ronald prueba su nodo sin gateway real (red simulada y llamadas gRPC directas).
- Josué prueba su gateway sin Raft (clúster falso).
- La persistencia real de Josué se enchufa al Raft de Ronald al final, porque los dos programan
  contra la misma interfaz.

**Hitos de la fase:**

| Hito | Criterio de salida | Línea |
|---|---|---|
| HR — Raft probado | R-03 a R-09 verdes; checker de invariantes sin violaciones con ≥ 500 semillas | R |
| HJ — Plataforma lista | J-11 (contrato verde contra el clúster falso) y J-14 (fallos dobles en el Compose) | J |
| H4 — Sistema nativo funcional | Contrato **sin cambios** verde contra F2 real en 5 nodos (RJ-03) | R + J |
| H5 — **Entrega 2** ✅ | Informe completo + issue en GitHub (RJ-11), **1 ene 2027** | R + J |
| H6 — Dos fallos verificados | Clases de pares con evidencia y 0 escrituras confirmadas perdidas (RJ-05 a RJ-07) | R + J |

---

## 2. Acuerdos de interfaz de la Fase 2

Son la **única** superficie de contacto entre las dos líneas. Lo que está aquí no se cambia sin
avisar (regla de §0).

**Regla de materialización.** Los bloques de código de A3 y A5 se copian **literalmente** al
repositorio. Si los dos lo hacen por su cuenta, git fusiona sin conflicto (el contenido es
idéntico), así que nadie espera al otro para empezar.

### A1. Topología, nombres y puertos

| Pieza | Acuerdo |
|---|---|
| Nodos | 5: `n1`..`n5`. Un contenedor por nodo con **dos procesos**: `storage` y `gateway` (D19) |
| Shards | `S = 8` por defecto (configurable; RJ-04 midió S = 4 y S = 16 y se quedó en 8). RF = 5: cada nodo aloja **una réplica de cada shard** |
| Identificadores | `replica_id = "s{shard}/{node_id}"` (p. ej. `s3/n2`). `node_id` estable; `incarnation` nueva (UUID) en cada arranque de proceso |
| Posición de historia | `seq` del contrato = **índice del log de Raft**. `commit_seq` = commitIndex, `applied_seq` = lastApplied |
| Puertos (dentro del contenedor) | storage gRPC `7000`; gateway HTTP `8080` |
| Puertos publicados | gateways en `127.0.0.1:8081`..`8085`; storage no se publica |
| Datos | Volumen por nodo en `/data`: `/data/s{shard}/raft.log` y `hardstate.json` (`snapshot.bin` era de J-07, descartada: no hay snapshots) |
| Evidencia | `./runs` montado en `/runs`; `DVS_RUN_DIR=/runs/<run_id>`, como en F1 |
| PIDs | El supervisor del contenedor escribe `/run/dvs/storage.pid` y `/run/dvs/gateway.pid` (para `kill -9` de un proceso) |
| Proyecto Compose | `dvs-f2` (el inyector solo actúa sobre contenedores con esa etiqueta) |

### A2. Configuración F2 (YAML)

Mismo fichero para todos los nodos (`deploy/native/config.native.yaml`). Las secciones de F1
(`timeouts_ms`, `limits`, `admission`, `collections`, `api_keys`, `fault_injection`) se
mantienen **iguales**. Las nuevas son opcionales en el modelo, así que el YAML de F1 sigue
validando. **Excepción (RJ-04):** los plazos de `timeouts_ms` que la calibración fija aparte para
F2, cada uno con su motivo en `tests/unit/test_config_native.py` (`CALIBRATED_FOR_PHASE_2`); hoy
`map_cache_ttl` (0 en F2: el mapa es una lectura en memoria del seguimiento de líderes).

```yaml
cluster:
  num_shards: 8
  replication_factor: 5        # = número de nodos
  write_quorum: null           # null = mayoría (3)

nodes:
  - { node_id: n1, storage: "n1:7000", gateway: "n1:8080" }
  - { node_id: n2, storage: "n2:7000", gateway: "n2:8080" }
  - { node_id: n3, storage: "n3:7000", gateway: "n3:8080" }
  - { node_id: n4, storage: "n4:7000", gateway: "n4:8080" }
  - { node_id: n5, storage: "n5:7000", gateway: "n5:8080" }

raft:
  tick_ms: 50                  # el núcleo Raft cuenta el tiempo en ticks (feature 003)
  heartbeat_ms: 100            # = 2 ticks
  election_timeout_ms: [1000, 2000]   # = [20, 40) ticks, aleatorio; RJ-04 lo mantiene
  rpc_timeout_ms: 500
  max_entries_per_append: 256
  max_uncommitted: 1000        # propuestas sin comprometer por grupo; más → overloaded
  pre_vote: true               # una réplica aislada no sube su término (spec 003, REQ-1.8)
  check_quorum: true           # un líder sin mayoría renuncia solo (spec 003, REQ-7.5)

storage:
  data_dir: /data
  fsync: true                  # false SOLO en tests unitarios
  snapshot_every: 0            # 0 = sin snapshots (J-07 descartada: el log no se compacta)

node:
  command_queue: 1000          # por réplica; llena → overloaded

gateway:
  status_poll_ms: 500          # sondeo de Status para conocer líderes (1000 hasta RJ-04)
  leader_retry: 1              # reintentos con la pista not_leader dentro del plazo
```

### A3. Contrato gRPC interno (`proto/dvs/v1/internal.proto`)

```proto
// Contrato interno de la Fase 2: gateway → storage y storage ↔ storage.
// Reglas: no se reutilizan ni se borran números de campo; todo mensaje lleva `version` (= 1).
syntax = "proto3";

package dvs.v1;

// ── gateway → storage ──────────────────────────────────────────────
service ShardNode {
  rpc Write(WriteRequest) returns (WriteReply);
  rpc Search(SearchRequest) returns (SearchReply);
  rpc Get(GetRequest) returns (GetReply);
  rpc Status(StatusRequest) returns (StatusReply);
}

// ── storage ↔ storage: un grupo Raft por shard ─────────────────────
service Raft {
  rpc RequestVote(VoteRequest) returns (VoteReply);
  rpc AppendEntries(AppendRequest) returns (AppendReply);
}

// ── ganchos de fallos: solo si fault_injection.enabled ─────────────
service Admin {
  rpc InjectDelay(DelayRequest) returns (AdminReply);
  rpc DropPeers(DropRequest) returns (AdminReply);   // solo tests locales; en Docker, iptables
  rpc ClearFaults(ClearRequest) returns (AdminReply);
}

message Vector {
  uint32 dim = 1;
  bytes data = 2;                    // float32 little-endian ('<f4'), dim * 4 bytes
}

message WriteOp {
  string kind = 1;                   // upsert | insert | update | delete
  string collection = 2;
  string id = 3;
  string request_id = 4;
  Vector vector = 5;                 // ausente: delete, o update sin vector
  optional bytes metadata_json = 6;  // JSON canónico; ausente: delete, o update sin metadatos
  bytes fingerprint = 7;
}

message Error {
  string code = 1;                   // código del contrato: invalid_argument, idempotency_conflict, ...
  string message = 2;
}

message WriteResult {
  string status = 1;                 // ok | already_exists | not_found | idempotency_conflict
  uint32 shard = 2;
  uint64 seq = 3;                    // índice del log de Raft = token
  string id = 4;
  optional bool created = 5;
  optional bool existed = 6;
}

message OpOutcome {
  oneof outcome {
    WriteResult result = 1;
    Error error = 2;
  }
}

message WriteRequest {
  uint32 version = 1;
  uint32 shard = 2;
  repeated WriteOp ops = 3;          // todas del mismo shard
  uint32 timeout_ms = 4;             // plazo del líder para confirmar
}

message WriteReply {
  uint32 version = 1;
  string status = 2;                 // ok | not_leader | not_ready
  string leader_hint = 3;            // node_id del líder, si se conoce (status = not_leader)
  uint64 term = 4;
  repeated OpOutcome outcomes = 5;   // mismo orden que ops (solo con status = ok)
}

message SearchRequest {
  uint32 version = 1;
  string query_id = 2;
  uint32 shard = 3;
  string collection = 4;
  Vector vector = 5;
  uint32 k = 6;
  bytes filter_json = 7;             // filtro ya validado, en la sintaxis del contrato; vacío = sin filtro
  string consistency = 8;            // eventual | read_your_writes | strong
  uint64 min_seq = 9;                // read_your_writes: token de ese shard
}

message Hit {
  string id = 1;
  double dist = 2;
  bytes metadata_json = 3;
  uint64 version = 4;
}

message SearchReply {
  uint32 version = 1;
  string status = 2;                 // ok | stale | unserved | not_leader
  uint32 shard = 3;
  string replica_id = 4;             // "s{shard}/{node_id}"
  uint64 applied_seq = 5;
  repeated Hit hits = 6;
  double latency_ms = 7;
  string leader_hint = 8;
  uint64 term = 9;
}

message GetRequest {
  uint32 version = 1;
  uint32 shard = 2;
  string collection = 3;
  string id = 4;
  string consistency = 5;
  uint64 min_seq = 6;
}

message GetReply {
  uint32 version = 1;
  string status = 2;                 // ok | not_found | stale | unserved | not_leader
  uint32 shard = 3;
  string replica_id = 4;
  uint64 applied_seq = 5;
  string id = 6;
  Vector vector = 7;
  bytes metadata_json = 8;
  uint64 seq = 9;                    // versión: índice de la escritura vigente
  string leader_hint = 10;
}

message StatusRequest {
  uint32 version = 1;
}

message ReplicaState {
  string replica_id = 1;
  uint32 shard = 2;
  string role = 3;                   // leader | follower | pre_candidate | candidate
  bool ready = 4;
  uint64 term = 5;
  string leader_hint = 6;
  uint64 last_index = 7;
  uint64 commit_seq = 8;             // commitIndex
  uint64 applied_seq = 9;            // lastApplied
  uint64 elections = 10;             // elecciones iniciadas por esta réplica
  uint32 queue_depth = 11;
}

message StatusReply {
  uint32 version = 1;
  string node_id = 2;
  uint32 pid = 3;
  string incarnation = 4;
  repeated ReplicaState replicas = 5;
}

message Entry {
  uint64 index = 1;
  uint64 term = 2;
  bytes command = 3;                 // WriteOp serializado; vacío = no-op del líder recién elegido
}

message VoteRequest {
  uint32 version = 1;
  uint32 shard = 2;
  uint64 term = 3;
  string candidate_id = 4;
  uint64 last_log_index = 5;
  uint64 last_log_term = 6;
  bool pre_vote = 7;                 // ronda de pre-voto: no cambia término ni voto de quien responde
}

message VoteReply {
  uint32 version = 1;
  uint64 term = 2;
  bool vote_granted = 3;
  bool pre_vote = 4;
}

message AppendRequest {
  uint32 version = 1;
  uint32 shard = 2;
  uint64 term = 3;
  string leader_id = 4;
  uint64 prev_log_index = 5;
  uint64 prev_log_term = 6;
  repeated Entry entries = 7;        // vacío = heartbeat
  uint64 leader_commit = 8;
  uint64 read_ctx = 9;               // ronda de ReadIndex (0 = ninguna); el seguidor la devuelve
}

message AppendReply {
  uint32 version = 1;
  uint64 term = 2;
  bool success = 3;
  uint64 match_index = 4;            // success: último índice que coincide
  uint64 conflict_index = 5;         // !success: para retroceder nextIndex rápido
  uint64 conflict_term = 6;
  uint64 read_ctx = 7;               // eco del read_ctx recibido
}

message DelayRequest {
  uint32 version = 1;
  repeated uint32 shards = 2;        // vacío = todos
  repeated string ops = 3;           // subconjunto de search, get, write, append, vote; vacío = todas
  uint32 ms = 4;
  string mode = 5;                   // block (CPU ocupada) | async (espera sin bloquear)
}

message DropRequest {
  uint32 version = 1;
  repeated string peers = 2;         // node_id con los que se descarta el tráfico Raft (en ambos sentidos)
}

message ClearRequest {
  uint32 version = 1;
}

message AdminReply {
  bool ok = 1;
  string message = 2;
}
```

**Destino de cada llamada (añadido en la revisión de J-16).** Toda llamada interna lleva en sus
metadatos gRPC la cabecera `dvs-to` con el `node_id` al que va dirigida (`codec.DESTINATION_HEADER`).
El nodo que no es ese destino la rechaza con `FAILED_PRECONDITION` sin hacer nada, y quien llama
rehace su canal para resolver otra vez el nombre; en `Raft` la cabecera es obligatoria
(`INVALID_ARGUMENT` si falta) y en `ShardNode` se comprueba si viene (la sonda y las
herramientas no la mandan). Motivo: Docker da a un contenedor reiniciado la IP libre, que puede
ser la vieja de otro nodo; sin la comprobación, la respuesta de n1 se contaba como de n2.

### A4. Semántica de las respuestas del nodo y su traducción en el gateway

| Situación en el nodo | Lo que responde | Lo que hace el transporte del gateway |
|---|---|---|
| Proceso caído, conexión rechazada o partición | (gRPC) `UNAVAILABLE` | `ReplicaUnreachable` |
| Plazo de la llamada vencido | (gRPC) `DEADLINE_EXCEEDED` | `TransportTimeout` (en escrituras: resultado **desconocido**) |
| Cola de comandos de la réplica llena | (gRPC) `RESOURCE_EXHAUSTED` | `ReplicaOverloaded` → 429 |
| Escritura en una réplica que no es líder | `WriteReply.status = not_leader` + `leader_hint` | `NotPrimary`; actualiza el líder con la pista y reintenta (`leader_retry`) |
| Lectura `strong` en una réplica que no es líder | `status = not_leader` + `leader_hint` | Actualiza el líder y reintenta dentro del plazo; si no llega, el shard falta como `unserved` |
| Réplica no lista (arrancando o poniéndose al día) | `status = unserved` / `not_ready` | Otra réplica / `Unavailable` (503) |
| Réplica atrasada respecto al token (RYW) | `status = stale` + `applied_seq` | Redirige al líder (como en F1) |
| Error de una operación concreta | `OpOutcome.error.code` (código del contrato) | El `DVSError` de ese código |
| La entrada se propuso pero no se confirmó a tiempo, o se perdió el liderazgo después de proponerla | `OpOutcome.error.code = deadline_exceeded` | 504: resultado **desconocido**; el cliente reintenta con el mismo `request_id` |
| No hay líder (elección en curso), o el líder no está listo | `status = not_ready` o `not_leader` sin pista | `Unavailable` (503, reintentable): es la ventana `T_FAILOVER` de REQ-7.2 |

### A5. Interfaz de persistencia de un grupo Raft (`src/dvs/native/persistence/api.py`)

Ronald la **consume** desde Raft (R-03 la implementa en memoria para sus tests). Josué la
**implementa** en disco (J-05). El nodo llama a estos métodos desde un hilo y no responde a un
voto ni a un AppendEntries hasta que vuelven.

```python
"""Almacenamiento durable de un grupo Raft (acuerdo A5 de docs/PLAN_FASE2.md).

Una instancia por réplica (un shard en un nodo). Las llamadas son SÍNCRONAS y vuelven solo
cuando lo escrito es durable (fsync): el nodo las ejecuta en un hilo y no responde a un voto ni
a un AppendEntries hasta que vuelven.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class RaftEntry:
    index: int  # >= 1, contiguo
    term: int  # >= 1
    command: bytes  # WriteOp serializado (proto); b"" = no-op del líder


@dataclass(frozen=True, slots=True)
class HardState:
    term: int = 0
    voted_for: str | None = None  # node_id


class RaftLogStore(Protocol):
    def load(self) -> tuple[HardState, list[RaftEntry]]:
        """Estado tras un arranque. Una cola rota (crash a mitad de escritura) se descarta."""
        ...

    def save_hard_state(self, state: HardState) -> None:
        """Durable al volver."""
        ...

    def append(self, entries: Sequence[RaftEntry]) -> None:
        """Añade al final (entries[0].index == último índice + 1). Durable al volver: un fsync
        por llamada, no por entrada."""
        ...

    def truncate_from(self, index: int) -> None:
        """Borra las entradas con índice >= index (reconciliación). Durable al volver."""
        ...

    def close(self) -> None: ...
```

**Decisión asociada (la registra Ronald en R-19):** el log **no se compacta**. Con la escala del
proyecto (unas 12 500 entradas por shard con 100 000 vectores y S = 8) cabe entero en disco y en
memoria. Por eso no hace falta `InstallSnapshot`: un nodo atrasado se pone al día con
AppendEntries normales. El snapshot local (J-07, P1) solo acelera el arranque.

### A6. Arranque de procesos

| Proceso | Comando | Entorno |
|---|---|---|
| storage | `python -m dvs.native.node` | `DVS_CONFIG`, `DVS_NODE_ID`, `DVS_RUN_DIR`, `DVS_DATA_DIR` (opcional: sustituye a `storage.data_dir`) |
| gateway | `uvicorn dvs.api.main_native:app --host 0.0.0.0 --port 8080` | `DVS_CONFIG`, `DVS_NODE_ID`, `DVS_RUN_DIR` |
| storage falso (para probar el gateway sin Raft) | `python -m tools.fake_cluster --node-id nX` | Mismo entorno; lo elige `DVS_STORAGE_IMPL=fake` en el supervisor (desde RJ-02 el defecto es `real`) |

- Los dos procesos leen además `DVS_LOG_LEVEL` (opcional, por defecto `INFO`): el nivel de los
  loggers `dvs.*`. `DEBUG` añade los eventos de lectura de A8; las librerías siguen en `INFO`.

- El gateway habla con los **5** storage, no solo con el de su nodo.
- **Salud del gateway** (`/v1/health`): 200 si, según su último sondeo, cada shard tiene al menos
  una réplica lista; si no, 503.
- **Salud del storage:** `python -m dvs.native.probe` hace `Status` contra `localhost:7000`.

### A7. Estado (`/v1/admin/status`) y cambios en el modelo compartido

La forma de F1 se mantiene y solo **se añaden** campos. Así `durability_check` y el análisis de
F1 siguen funcionando.

```json
{"map_version": 7,
 "nodes": [{"node_id": "n1", "pid": 0, "incarnation": "...", "reachable": true}],
 "replicas": [{"replica_id": "s0/n1", "shard": 0, "role": "leader|follower|pre_candidate|candidate",
               "ready": true, "term": 3, "leader_hint": "n1", "node_id": "n1", "pid": 0,
               "incarnation": "...", "last_index": 0, "commit_seq": 0, "applied_seq": 0,
               "elections": 0}]}
```

Cambios en `core/model.py` y `coordinator/` (los hace Josué en J-03 y J-10, sin romper F1):
- `ReplicaStatus.role` admite además `leader | follower | pre_candidate | candidate`.
- `ReplicaStatus` gana `term`, `leader_hint`, `last_index`, `elections` y `queue_depth` (el de
  `ReplicaState` en A3; añadido en J-03), con valores por defecto.
- `ShardSearchRequest` gana `consistency` (por defecto `eventual`).
- `ShardTransport.get` gana `consistency`.
- El nodo necesita saber cuándo una lectura es `strong` para hacer ReadIndex.
- `map_version` del gateway sube cada vez que cambia el líder conocido de un shard.

### A8. Logs de F2

- **Fichero:** mismo formato que F1: `${DVS_RUN_DIR}/logs/<componente>-<pid>.jsonl`, con
  componente `storage-nX` o `gateway-nX`.
- **Campos comunes:** `ts`, `mono`, `level`, `component`, `pid`, `event`, `msg`, más `node_id` e
  `incarnation`.
- **Campos según el evento:** `shard`, `replica_id`, `role`, `term`, `seq` (índice),
  `commit_seq`, `applied_seq`, `request_id`, `query_id`, `leader_hint`.

| Proceso | Eventos |
|---|---|
| storage (Ronald) | `storage.started` (con `recovered_entries` y `recovery_ms`), `raft.pre_vote_started`, `raft.election_started`, `raft.vote_granted`, `raft.leader_elected`, `raft.stepped_down` (con `reason`: `check_quorum` = líder sin mayoría, `higher_term` = vio un término mayor), `raft.append_rejected`, `raft.truncated` (con `from_index`: **evidencia de reconciliación**), `replica.ready`, `replica.not_ready`, `write.committed`, `write.dedup_hit`, `write.timeout`, `write.leadership_lost`, `fault.set`, `fault.cleared`. Del proceso y de los canales (añadidos durante la fase): `storage.stopped`, `storage.exit`, `storage.fatal` (error de disco, C4-1), `storage.corrupt` (log corrupto), `raft.peer_unreachable`, `raft.peer_recovered` (racha de fallos hacia un par), `raft.peer_backlog`, `raft.peer_misaddressed` (A3, `dvs-to`) |
| gateway (Josué) | `gateway.ready`, `leader.changed` (shard, viejo, nuevo, término), `write.done`, `write.not_leader_retry`, `search.done`, `search.hedge`, `search.stale_redirect`, `search.leader_retry`, `map.refresh_failed` |

**Lecturas (añadido en RJ-08, para que el `query_id` llegue a todos los componentes que tocan
una búsqueda, REQ-10.1):**
- storage: `read.served`, a nivel **DEBUG**, una vez por lectura que llega a una réplica, con
  `op` (`search` \| `get`), `query_id` (solo `search`), `consistency`, `min_seq`, `applied_seq`
  (la posición desde la que se respondió), `filtered` (si había filtro), `status` (`ok`, `not_found`, `stale`, `unserved`,
  `not_leader`, `overloaded` o `abandoned` si el solicitante se fue), `hits` y `latency_ms`. A
  nivel DEBUG porque con ~30 búsquedas/s y 8 shards serían ~240 líneas/s en el clúster: lo
  activan la traza del informe y la depuración (`DVS_LOG_LEVEL`, A6), no la carga normal;
- gateway: `search.hedge`, `search.stale_redirect` y `search.leader_retry` llevan `query_id`;
  `search.done` añade `consistency`, `hedges`, `redirects` y `shards` (por shard: réplica que
  respondió o `null`, estado o motivo de la falta y `applied_seq`, como `shards` en la respuesta
  HTTP).

Nunca se registran claves de API ni vectores completos (REQ-9.3); de un filtro solo se registra
que lo hay, no su contenido.

### A9. Ganchos de fallos

| Fallo | Cómo | Quién lo implementa |
|---|---|---|
| Nodo completo (todos sus procesos) | `docker kill` / `docker pause` del contenedor | Josué (J-14) |
| Un proceso | `kill -9 $(cat /run/dvs/<storage\|gateway>.pid)` dentro del contenedor | Josué (J-13 pidfiles, J-14) |
| Retraso o pérdida de red | `tc netem` en el contenedor (`NET_ADMIN`) | Josué (J-14) |
| Partición (p. ej. `n1,n2 \| n3,n4,n5`) y heal | `iptables` entre contenedores | Josué (J-14) |
| Réplica o shard lento | `Admin.InjectDelay`. Servidor: Ronald (R-14). Cliente CLI `python -m dvs.native.faults`, que se ejecuta con `docker compose exec`: Josué (J-14) | R + J |
| Partición de Raft en tests locales sin Docker | `Admin.DropPeers` | Ronald (R-14) |

### A10. Propiedad de carpetas

| Dueño | Carpetas y ficheros |
|---|---|
| **Ronald** | `src/dvs/native/raft/`, `src/dvs/native/replica.py`, `src/dvs/native/node/`, `tests/unit/native/raft/`, `tests/integration/native/` |
| **Josué** | `proto/`, `src/dvs/native/proto/` (generado), `src/dvs/native/codec.py`, `src/dvs/native/persistence/` (salvo `api.py`, que es acuerdo), `src/dvs/native/transport.py`, `src/dvs/native/leaders.py`, `src/dvs/native/faults.py`, `src/dvs/native/probe.py`, `src/dvs/api/main_native.py`, `tools/fake_cluster/`, `deploy/native/`, `experiments/`, `src/dvs/client/`, `tests/contract/`, `tests/unit/native/{persistence,codec,transport,leaders}/` |
| **Compartidos** (cambio avisado en el PR) | `src/dvs/core/model.py`, `src/dvs/coordinator/` (en F2 los cambia Josué y Ronald revisa), `src/dvs/config.py` (Josué), `src/dvs/api/app.py` (Josué), `pyproject.toml`, `Makefile` (una sección por persona), `docs/interfaces_internas.md` (Josué), `docs/00_introduccion.md` (Ronald), `src/dvs/native/persistence/api.py` y `tests/unit/native/log_store_contract.py` (acuerdo A5 y sus tests de contrato), `src/dvs/native/raft/messages.py` (mensajes Raft que traduce el codec de Josué) |

**Ramas:** cada uno en la suya (`ronald_fs2`, `josue_fs2`), con PR pequeños a `main` que revisa el
otro.

---

## 3. Línea R — Ronald: consenso y nodo de almacenamiento

### 3.1 Preparación

- [x] **R-01** — SDD de las features **003 (Raft por shard)** y **004 (réplica + nodo + lecturas
  por nivel)** en `.sdd/`: spec, plan y tasks, con el Constitution Check. Persistencia y gateway
  quedan fuera de estas features (son de Josué) · hecho cuando: los dos planes están aprobados y
  citan los acuerdos A3, A4 y A5.
- [x] **R-02** — Cerrar **C1** (ventana de failover): las escrituras del shard afectado fallan
  con 503 reintentable durante la elección, acotada por `T_FAILOVER` ≤ 10 s. Preguntar al
  profesor si hace falta (antiguo T007). Registrarlo en la spec 001 (REQ-7.2) y en
  `00_introduccion.md` · cubre: REQ-7.2.

### 3.2 Bloque R-A — Raft puro (sin red ni disco), en `src/dvs/native/raft/`

Todo este bloque se prueba **sin sleeps**: reloj, aleatoriedad y red inyectados.

- [x] **R-03** ★ — Tipos y estado del nodo Raft + `MemoryLogStore` (implementa A5 en memoria y
  sobrevive al "reinicio" simulado conservando solo lo persistido). Materializar
  `persistence/api.py` literalmente desde A5 si aún no existe · hecho cuando: tests de la tienda
  en memoria (append contiguo, truncado, recarga).
- [x] **R-04** ★ — **Elección:**
  - timeout aleatorio en el rango de la configuración (RNG y reloj inyectados);
  - `RequestVote` con la regla de "log al menos tan actualizado";
  - un voto por término, **persistido antes de responder**;
  - un término mayor en cualquier mensaje → follower.

  Cubre: REQ-7.5 · hecho cuando: tests de elección con votos divididos, candidato con log viejo
  rechazado y no doble voto tras un reinicio (P7) (dep: R-03).
- [x] **R-05** ★ — **Replicación y commit:**
  - `AppendEntries` con `prev_log_index`/`prev_log_term`;
  - truncado de entradas en conflicto (reconciliación, evento `raft.truncated`);
  - `nextIndex`/`matchIndex` con retroceso rápido (`conflict_index`/`conflict_term`);
  - heartbeats;
  - `commitIndex` avanza **solo** con entradas del término actual (Figura 8);
  - el líder recién elegido añade una **no-op**.

  Cubre: REQ-7.3, REQ-7.6, D05 · hecho cuando: tests guionizados de seguidores atrasados, con
  huecos y con entradas divergentes (dep: R-04).
- [x] **R-06** ★ — **Red simulada determinista** (semilla): retraso, pérdida, duplicado,
  reordenamiento, partición y crash/restart que conserva solo lo persistido. Escenarios
  guionizados:
  - cae el líder → nuevo líder;
  - partición 2|3: la minoría no confirma;
  - heal → el líder viejo trunca;
  - líder zombi (P4).

  Hecho cuando: todos verdes en `make test` sin sleeps (dep: R-05).
- [x] **R-07** ★ — **Checker de invariantes** (Election Safety, Log Matching, Leader
  Completeness, State Machine Safety) en cada paso de la simulación, más un fuzz con N semillas
  (rápido en `make test`; ≥ 500 semillas en un modo largo) · hecho cuando: 0 violaciones, y una
  mutación deliberada (p. ej. quitar la regla de la Figura 8) se detecta (dep: R-06).
- [x] **R-08** ★ — **API de propuesta y aplicación:**
  - `propose(command)` → futuro con `(índice, término)`, que se resuelve al **aplicarse** la
    entrada;
  - si se pierde el liderazgo antes, falla con "resultado desconocido";
  - callback de aplicación en orden estricto y `applied ≤ commit` siempre.

  Hecho cuando: tests de propuesta con cambio de líder a mitad (dep: R-05).
- [x] **R-09** ★ — **ReadIndex** para `strong`: el líder registra `commitIndex`, confirma que sigue
  siéndolo con una ronda de heartbeats a la mayoría y espera `applied ≥ readIndex` (requiere la
  no-op del término comprometida) · cubre: REQ-4.3, G7 · hecho cuando: test de que un líder
  aislado no sirve una lectura `strong` obsoleta (dep: R-08).

### 3.3 Bloque R-B — Réplica y proceso nodo

- [x] **R-10** ★ — **Réplica de shard** (`native/replica.py`): Raft + `ShardCore` + dedup en el
  líder (tabla aplicada + tabla en vuelo, como en F1) + timeout de escritura + niveles de
  lectura:
  - `eventual`: réplica lista con su prefijo aplicado;
  - `read_your_writes`: `stale` si `applied < min_seq`, sin esperar;
  - `strong`: ReadIndex en el líder; `not_leader` en un follower.

  Estado **listo**: tras un arranque, no sirve lecturas hasta que `applied ≥ commit` del líder
  conocido al reincorporarse y ha aplicado una entrada del término de ese líder (lo segundo se añadió en
  la revisión previa a la entrega: un líder que también acaba de arrancar anuncia un `commit` de 0, y el
  seguidor quedaba listo con el estado vacío; `experiments/results/f2/restart-all/`). Un hilo de máquina de estados por réplica (aplicar y buscar en
  orden, D12); el bucle asyncio queda solo para el I/O de Raft, para que una búsqueda pesada no
  retrase los heartbeats.

  Cubre: HU-4, REQ-5.4, REQ-6.1–6.3, REQ-7.4, D07, D08, D12 · hecho cuando: tests con la red
  simulada de dedup tras un cambio de líder, de ventana `stale` y de réplica no lista tras un
  reinicio (dep: R-08, R-09).
- [x] **R-11** ★ — **Proceso nodo** (`python -m dvs.native.node`, A6):
  - S réplicas;
  - servidor gRPC con `ShardNode`, `Raft` y `Admin`;
  - un canal por par con deadline por llamada;
  - cola de comandos acotada por réplica (`RESOURCE_EXHAUSTED` al llenarse);
  - `incarnation` nueva y carga del log al arrancar;
  - nada bloqueante en el bucle: `fsync` y CPU en hilos.

  Cubre: D10, D12, D13, D14 · (usa: J-02, J-03, J-04; si aún no están, `make proto` local desde
  A3) (dep: R-10).

  Hecho en `native/node/` (`grpc_bus.py`, `server.py`, `process.py`, `__main__.py`), con el
  `FileLogStore` de J-05 en `<data_dir>/s{shard}/`. Salida: 0 con SIGTERM, 2 configuración
  inválida o `DVS_NODE_ID` desconocido, 3 log corrupto (no arranca vacío), 70 error de disco en
  marcha (C4-1). Comprobado además: el contrato sin cambios pasa contra 5 procesos nodo reales
  con el gateway nativo delante.

  **Corregido en la revisión de J-16 (fallo de seguridad).** Con `docker kill` de dos nodos a la
  vez, Docker reasignó a cada uno la IP vieja del otro y el canal del líder hacia `n2` llegó a
  n1, que contestaba: el líder contaba la copia de n1 como si fuera de n2. Se vio como una réplica
  de n2 atascada para siempre (el líder creía que tenía una entrada que solo tenía n1), y lo mismo
  podía hacer contar dos veces una copia o un voto. Arreglo: la cabecera `dvs-to` de A3 y la
  regla REQ-4.8 de la spec 004; tests que fallan sin él, y en Docker 6 de 6 ejecuciones sin
  atascos (antes, 4 de 8 con alguna réplica atascada).
- [x] **R-12** ★ — **Respuestas según A4** (a nivel de réplica; su traducción a gRPC entra en R-11): `not_leader` + pista, `stale`, `unserved`,
  `not_ready`, errores por operación y `deadline_exceeded` cuando el resultado es desconocido ·
  hecho cuando: un test por fila de A4 contra un nodo local (dep: R-11).
- [x] **R-13** — **Observabilidad del nodo** (a nivel de réplica; el `Status` por gRPC entra en R-11): eventos de A8 con `term`, `seq`, `incarnation` y
  `role`; `Status` con el estado de A3 (incluido el contador `elections` y `queue_depth`) ·
  cubre: REQ-10.1, 10.2, 10.5, D17 (dep: R-11).
- [x] **R-14** — **Ganchos de fallo del lado servidor** (estado y efecto en la réplica; el servicio `Admin` por gRPC entra en R-11): `Admin.InjectDelay` por shard y por
  operación (`block`/`async`), `DropPeers` y `ClearFaults`, solo con `fault_injection.enabled` ·
  hecho cuando: tests locales de cada gancho (dep: R-11).
- [x] **R-15** ★ — **Integración nativa local** (`make test-native`, marca `native`): 5 procesos
  nodo en localhost con gRPC real y tienda en memoria o en un directorio temporal:
  - elección inicial y líderes repartidos;
  - escrituras y lecturas en los 3 niveles;
  - matar el líder de un shard → nuevo líder y **0 escrituras confirmadas perdidas**;
  - reiniciar un nodo → `replica.ready`;
  - `DropPeers` para partición 2|3 y heal.

  Hecho cuando: verde de forma repetible (dep: R-12, R-14).

  Hecho en `tests/integration/native/` con `FileLogStore` **con `fsync`** (J-05) y el
  coordinador del gateway como cliente. Además: un error de disco real (límite `RLIMIT_FSIZE`)
  detiene ese proceso con código 70 y los otros cuatro siguen. Verde 6 de 6 ejecuciones, también
  con los tiempos de producción (`DVS_NATIVE_RAFT=config`) y con la CPU saturada. `T_FAILOVER`
  del shard cuyo líder recibe `kill -9`: 0,7–1,1 s con los tiempos del test y 1,1–1,5 s con los
  de producción (techo: 10 s).
- [x] **R-16** — **Rendimiento básico del nodo:** latencia de commit con 5 réplicas,
  heartbeats/s con S = 8 y uso de CPU. Si hace falta, agrupar los AppendEntries de varios grupos
  por par de nodos (P1) · hecho cuando: números anotados para RJ-04 (dep: R-15).

  Hecho con `make perf-native` (5 procesos, tiempos de producción, 100 000 vectores, `fsync`):
  - escritura con 8 clientes: p99 49 ms (984/s);
  - búsqueda dentro de una réplica: p99 11 ms;
  - 0 elecciones en 5 min de carga mixta con 16 clientes;
  - reinicio con 132 000 entradas: listo en 2,5 s;
  - memoria por nodo: 350–640 MB;
  - 320 latidos/s en el clúster (CPU en reposo ≈ 10 % por nodo).

  No hizo falta agrupar mensajes por par de nodos. Hallazgo para RJ-04: las búsquedas se saturan
  en ~30–35/s sin parciales con 100 000 vectores (30/s con 2 clientes, p99 ≈ 100 ms; 35/s con 4;
  con 16 sin pausa, 52 respuestas/s pero casi todas parciales al plazo). El límite es el índice exacto en Python (~1 núcleo efectivo por nodo por el GIL), no el
  consenso. R-16 destapó y corrigió además que la réplica calculaba búsquedas ya abandonadas.

### 3.4 Informe (secciones de Ronald)

- [x] **R-17** ★ — Fichas completas (plantilla de `informe_arquitectura/03`) de **§3.3 proceso de
  almacenamiento**, **§3.4 consenso por shard** y **§3.5 máquina de estados**:
  - responsabilidad, ubicación, entradas y salidas, estado, dependencias y protocolo;
  - cómo decide, por qué este diseño, fallo propio, fallo de una dependencia y evidencia.
- [x] **R-18** ★ — **§5.1 argumento general** (RF = 5: cualquier par deja ≥ 3 réplicas por shard
  y ≥ 3 gateways) y **§5.2 tabla de clases de pares**, con por qué cada agrupación es válida
  (dep: R-17).
- [x] **R-19** ★ — **§6 registro de decisiones** final y `00_introduccion.md` al día:
  - D05, D10 (log sin compactar y sin InstallSnapshot), D11, C1;
  - las 17 decisiones de la metodología con respuesta o justificación de omisión;
  - el registro de sugerencias de IA en `fase3_verificacion/04`.

---

## 4. Línea J — Josué: contrato, persistencia, gateway, despliegue y verificación

### 4.1 Preparación

- [x] **J-01** — SDD de las features **005 (gateway nativo + cliente con failover)** y **006
  (persistencia, despliegue, inyección de fallos y verificación)**: spec, plan y tasks, en su
  copia local de `.sdd/` · hecho cuando: los dos planes están aprobados y citan los acuerdos de
  la §2.
  - Hecho en J-01 (breve): la spec es la 001, que ya cubría HU-1 a HU-11; 005 y 006 tienen
    plan y tareas cortos que resumen y enlazan este plan, con su Constitution Check.
    Además se cerró C1 en la spec y la constitución quedó aprobada.

### 4.2 Bloque J-A — Contrato en código y persistencia (va primero: Ronald lo usa en R-11)

- [x] **J-02** ★ — **Proto y generación:**
  - `proto/dvs/v1/internal.proto` literal desde A3;
  - target `make proto`;
  - `grpcio` y `protobuf` como dependencias de runtime explícitas (sin Ray) y `grpcio-tools` en
    `dev`;
  - código generado **versionado** en `src/dvs/native/proto/` (así nadie necesita
    `grpcio-tools` con la red lenta), excluido de ruff y mypy;
  - mypy estricto: `pyproject.toml` ya incluye `src/dvs/native/raft` y
    `src/dvs/native/persistence`; ampliar esa línea a todo `src/dvs/native` (sin reescribirla)
    y excluir `src/dvs/native/proto`.

  Cubre: D14.
- [x] **J-03** ★ — **Codec** (`native/codec.py`): `WriteOp`, `ShardSearchRequest/Result`,
  `GetResult` y `ReplicaStatus` ↔ protobuf, y también los **mensajes Raft** que ya existen en
  `src/dvs/native/raft/messages.py` (`VoteRequest`/`VoteReply` con `pre_vote`,
  `AppendRequest`/`AppendReply` con `read_ctx`, `RaftEntry`) ↔ `Vote*`/`Append*`/`Entry` de A3.
  Así el nodo de Ronald (R-11) solo tiene que llamar al codec.
  - El comando de una entrada Raft es el `WriteOp` de A3 serializado: `encode_command(op) ->
    bytes` y `decode_command(bytes) -> WriteOp`; `b""` es la no-op del líder.
  - Vectores `<f4` en bytes y metadatos en JSON canónico.
  - Filtro parseado ↔ JSON (añadir `filters.to_json`).
  - `DVSError` ↔ `Error`.
  - Los cambios del modelo de A7, sin romper F1: `RayShardTransport` y los fakes de tests se
    adaptan.

  Hecho cuando: tests de ida y vuelta con hypothesis (también de los mensajes Raft) y vectores
  idénticos bit a bit (dep: J-02).
- [x] **J-04** ★ — **Configuración F2:** secciones `nodes`, `raft`, `storage`, `node` y `gateway`
  de A2 en `config.py` (opcionales) + `deploy/native/config.native.yaml`. Validaciones:
  - ids de nodo únicos;
  - RF = número de nodos (decidido en J-04: A1 hace que cada nodo aloje una réplica de cada
    shard, y con RF menor faltaría una regla de colocación);
  - las mismas reglas que `RaftConfig` (`src/dvs/native/raft/config.py`), comprobadas sobre los
    ticks ya redondeados (decidido en J-04: así todo YAML aceptado arranca el nodo), con
    mensajes en ms: `tick_ms ≥ 1`, latido ≥ 1 tick y por debajo del mínimo de elección,
    mínimo < máximo, `max_entries_per_append ≥ 1`, `max_uncommitted ≥ 1`;
  - además (J-04): `write_quorum` nulo o igual a la mayoría, `node_id` con formato
    `[a-z0-9_-]{1,64}` y direcciones `host:puerto` válidas y sin repetir;
  - un método `raft_ticks()` (`config.raft.raft_ticks()`) que devuelva
    `(heartbeat_ticks, (min, max))` redondeando hacia arriba, para que el nodo construya su
    `RaftConfig` sin repetir la conversión; `config.peers_of(node_id)` da sus `peers`.

  Hecho cuando: el YAML de F1 sigue validando y los incoherentes se rechazan.
- [x] **J-05** ★ — **Log durable** (`native/persistence/`), con `FileLogStore` que implementa A5.
  La interfaz ya está en el repo (`persistence/api.py`, no se toca) y `MemoryLogStore`
  (`native/raft/memory_store.py`) es el comportamiento de referencia:
  - registro `[longitud | crc32 | índice | término | comando]`;
  - `append` con **un `fsync` por llamada**;
  - `truncate_from` durable;
  - `load` que descarta una cola rota;
  - decidido en J-05: un registro dañado **con registros válidos detrás** no es una cola rota
    sino corrupción del disco → `CorruptLogError` y la réplica no arranca (nunca olvida en
    silencio entradas que ya confirmó). Esa réplica queda caída (cuenta como uno de los dos
    fallos tolerados): arrancarla con el directorio borrado **no** es seguro, porque una réplica
    vacía vota y puede elegir a un líder sin una escritura confirmada. Perder el disco queda
    fuera del modelo crash-recovery y se declara (revisión del 2026-12-15);
  - la regla de la cola rota supone fallos de proceso o de contenedor (`kill -9`, `docker
    kill`); un corte de luz o un fallo del kernel podría dejar páginas fuera de orden y se
    vería como corrupción (la réplica no arranca, nada confirmado se pierde). Se declara en
    el informe, §3.6;
  - `hardstate.json` atómico (tmp + `fsync` + `rename` + `fsync` del directorio; en Windows,
    solo plataforma de desarrollo, el `fsync` del directorio no existe y se omite).

  Cubre: D10, REQ-7.3 · hecho cuando:
  - pasa los tests de contrato de `tests/unit/native/log_store_contract.py`: una clase de test
    que hereda `LogStoreContract` e implementa `make_store()` (directorio temporal) y
    `reopen()` (instancia nueva sobre el mismo directorio);
  - test que corta el fichero en **cada byte** de la última entrada y recupera el prefijo válido;
  - test con un subproceso matado con `kill -9` en mitad de appends;
  - test de que el `fsync` se llama antes de volver.
- [x] **J-06** — **Coste del `fsync`:** medir su latencia en el contenedor sobre el volumen. La
  unidad que importa es un `Ready` del núcleo: hasta tres llamadas durables seguidas
  (`truncate_from`, `append` de un lote y `save_hard_state`), aunque lo normal en el líder es un
  solo `append` con todas las propuestas acumuladas. Si hace falta, *group commit* (varias
  entradas por `fsync`). Resultado anotado para RJ-04 (P1) (dep: J-05).

  Medido con `python -m experiments.fsync_cost` (`FileLogStore` real, comandos reales de 575 B,
  300 repeticiones) en un contenedor sobre un volumen con nombre, como `/data`; evidencia en
  `experiments/results/f2/j06-fsync/`. p50 (p99) con `fsync`:
  - `append` de 1 entrada: 0,41 ms (0,79); de 64 entradas en una llamada: 0,61 ms (1,06);
  - `save_hard_state` (fichero temporal + rename + `fsync` del directorio): 1,0 ms (1,4);
  - un `Ready` de término nuevo (hard state + entrada): 1,4 ms (1,8).

  Sin `fsync`, todo por debajo de 0,2 ms: casi todo el coste es el `fsync`. Meter 64 entradas en
  un `fsync` cuesta casi lo mismo que una, así que el *group commit* natural del driver (un
  `append` por `Ready`) basta y no hace falta más. Muy por debajo del latido (100 ms) y del
  objetivo de escritura; R-16 midió escrituras con p99 de 49 ms con `fsync`. Declarado: el
  volumen está en el mismo disco que el host (en el host da lo mismo).
- [x] **J-07** — **Snapshot local** (P1) — **descartada con justificación**:
  - `export_state`/`import_state` de `ShardCore` y `VectorStore` (vectores, metadatos, tabla de
    dedup, `applied_seq`);
  - `SnapshotStore` atómico;
  - arranque = snapshot + reaplicar el resto del log.

  Sin `InstallSnapshot`, porque el log no se compacta (A5) · hecho cuando: restaurar da un
  estado idéntico (búsquedas bit a bit) (dep: J-05).

  **Cerrada sin implementar.** El snapshot local solo acelera el arranque, y el arranque ya es
  rápido: un nodo reiniciado con 132 000 entradas lee su log en 0,33 s y tiene sus 8 réplicas
  listas en 2,5 s (R-16, RNF-4). No mejora ninguna garantía, y tampoco ahorra memoria ni disco,
  porque el log no se compacta (A5). A cambio añadiría un segundo formato durable, reglas para
  tomarlo sin bloquear lecturas y un arranque de Raft desde una posición intermedia: más riesgo
  justo en la recuperación. `storage.snapshot_every` queda en 0. Registrado en el informe
  (`informe_arquitectura/06_registro_decisiones.md`, fila "Compactación del log").

### 4.3 Bloque J-B — Gateway nativo (sin Raft: contra el clúster falso)

- [x] **J-08** ★ — **Clúster falso** (`tools/fake_cluster/`): N servidores gRPC `ShardNode` en un
  proceso que comparten una `ShardCore` por shard.
  - Líder por shard configurable y pistas `not_leader`.
  - Modos por réplica controlados con `Admin`: caída, lenta, `unserved`, `stale`, `not_leader`.
  - Target `make run-native-fake`.
  - Modo un-nodo-por-proceso (`--node-id`) para el Compose.
  - Decidido en J-08: los modos (más `overloaded`, `internal`, `electing` y
    `unknown_outcome`, para cubrir toda la tabla A4) se controlan con una API de Python; los
    retrasos, también con `Admin.InjectDelay` y el `FaultState` del nodo real. En modo un nodo
    por proceso los seguidores no sirven lecturas (`unserved`, o `not_leader` en `strong`).

  Es el equivalente del stub de F1 (dep: J-03).
- [x] **J-09** ★ — **`GrpcShardTransport`** (`native/transport.py`):
  - un canal por nodo, reutilizado;
  - deadline por llamada y cancelación real del RPC al cancelar la espera;
  - traducción de A4;
  - `replica_id` como en A1;
  - nada bloqueante en el bucle.
  - Decidido en J-09: reconexión de 0,1 s a 1 s (la de gRPC por defecto llega a 2 min); lo que
    no está en A4 es, en una lectura, réplica inalcanzable y, en una escritura, resultado
    desconocido (504).

  Cubre: D09, D14 · hecho cuando: un test por fila de A4 contra el clúster falso (dep: J-08).
- [x] **J-10** ★ — **Seguimiento de líderes** (`native/leaders.py`) y `shard_map()` de F2:
  - las réplicas salen de la configuración estática;
  - el líder, de las pistas `not_leader` y del sondeo de `Status` (gana el mayor término);
  - `map_version` sube con cada cambio de líder.

  Ajustes del coordinador:
  - reintento acotado con la pista en escrituras y en lecturas `strong`, dentro del plazo;
  - `consistency` propagada a la réplica.

  Decidido en J-10: una pista sin término (el `GetReply` de A3 no lo trae) es una pista débil
  que corrige cualquier dato con término; sin líder conocido, se usa el nodo por defecto del
  shard (`s mod N`), que nombra al líder si no lo es.

  Cubre: D11, D15, REQ-7.2 · hecho cuando: test de cambio de líder a mitad de carga en el
  clúster falso (dep: J-09).
- [x] **J-11** ★ — **Gateway nativo** (`api/main_native.py`), con `create_app` y
  `CoordinatorBackend` reutilizados.
  - `/v1/health` y `/v1/admin/status` como en A6 y A7.
  - Target `make run-native-local`.
  - **Test de frontera:** ningún módulo de `dvs.native` ni `main_native` importa `ray`.
  - El montaje está en `native/gateway.py` (`build_app(config)`), para poder probarlo contra el
    clúster falso; `main_native.py` es solo el punto de entrada de uvicorn.

  Cubre: contrato completo, HU-9, HU-10 · hecho cuando: `make test-contract` **sin cambios**
  verde contra gateway + clúster falso, incluidos los `-m faults` con un shard caído en el falso
  (dep: J-10).
- [x] **J-12** ★ — **SDK con failover entre 5 gateways:**
  - un gateway que falla se marca caído con enfriamiento;
  - se reintenta en otro con el **mismo** `request_id`;
  - la historia registra qué gateway respondió.
  - Decidido en J-12:
    - solo se sospecha de un gateway que **no contesta** (conexión rechazada o cortada, o sin
      respuesta en el timeout). Un 503/504/429 significa que el gateway está vivo y el problema
      está detrás; se reintenta en el siguiente sin marcarlo;
    - el enfriamiento es creciente: 1 s, se duplica con cada fallo seguido, tope 10 s, y una
      respuesta lo reinicia (`FailoverPolicy`). Si todos están en sospecha, se prueba el que antes
      termina su enfriamiento;
    - la historia añade `gateway` (quién contestó) y `failed_attempts` (cada intento fallido con
      su gateway y motivo);
    - corregido de paso: el resultado desconocido mira **todos** los intentos, no solo el último.
      Un timeout seguido de una conexión rechazada en otro gateway sigue siendo desconocido.
  - Corregido en RJ-01: `test_two_of_five_gateways_die_and_every_write_is_applied_once` fallaba
    ~2 de cada 3 veces sin ningún error del sistema. Exigía que las escrituras **registradas**
    después de la caída las respondiera un superviviente, pero una escritura que respondió una
    víctima justo antes del `kill` puede registrarse después. Ahora mira las escrituras
    **iniciadas** después de la caída; 6 de 6 en verde.
  - Pruebas: `tests/unit/test_client_failover.py` (la política) y
    `tests/unit/native/test_gateway_failover.py` (5 gateways reales, 2 muertos con SIGKILL a mitad
    de carga, y una escritura aplicada cuya respuesta se pierde).

  Cubre: REQ-7.7, REQ-8.3, D15 · hecho cuando: test que mata 2 de 5 gateways (contra el clúster
  falso) y el cliente sigue sin duplicar escrituras.

### 4.4 Bloque J-C — Despliegue de 5 nodos e inyección de fallos

- [x] **J-13** ★ — **Imagen nativa sin Ray** (`deploy/native/Dockerfile` + variante offline para
  la red lenta):
  - supervisor por contenedor que lanza storage + gateway, escribe los pidfiles de A1 y
    relanza el proceso caído;
  - Compose `dvs-f2` de 5 nodos con un volumen por nodo, `NET_ADMIN`, `iproute2` e `iptables` y
    healthchecks;
  - `make up-native` y `make down-native`.
  - Decidido en J-13:
    - supervisor propio en Python (`deploy/native/supervisor.py`), sin dependencias nuevas;
    - relanza con pausa creciente (0,5 s → 5 s; vuelve a 0,5 s tras 10 s vivo) y **no** relanza el
      storage con salida 2 (configuración) o 3 (log corrupto: un nodo no vuelve vacío);
    - `DVS_STORAGE_IMPL=fake` por defecto y `real` con una variable (RJ-02 cambia el defecto);
    - el healthcheck de cada contenedor mira **solo su nodo** (`python -m dvs.native.probe`:
      storage responde a `Status` y gateway responde HTTP); `make up-native` espera aparte a que
      los 5 gateways den 200 (`deploy/native/check_cluster.py`);
    - versiones de la imagen fijadas en `deploy/native/constraints-image.txt`; la variante offline
      borra Ray del `.venv` copiado.
  - Verificado en Docker Desktop (Windows), con el storage falso y con el real:
    - 5 nodos sanos, gateways en `:8081`..`:8085` y `import ray` falla en la imagen;
    - `kill -9` por pidfile de un storage y de un gateway: vuelven con otro PID;
    - `docker stop` de un nodo termina limpio en 3,3 s;
    - con `DVS_STORAGE_IMPL=real`, `kill -9` del storage de n1 (líder de 6 de 8 shards): nuevos
      líderes, n1 se recupera desde `/data` y el checker de historias da 0 violaciones.
  - Revisado también en Linux (imagen `Dockerfile.offline`, `DVS_STORAGE_IMPL=real`):
    - 5 nodos sanos en 6 s, 40 de 40 réplicas listas y líderes repartidos;
    - contrato **sin cambios** verde contra los gateways de n1 y n4;
    - 4 clientes del SDK con failover entre los 5 gateways durante **dos fallos a la vez**
      (`kill -9` del storage de n3, que lideraba 3 shards, y `docker kill` del nodo n5): 8593
      escrituras confirmadas, 2 desconocidas y **0 violaciones** del checker; el supervisor
      relanzó el storage de n3, n5 volvió con `docker compose start` y las 40 réplicas quedaron
      listas otra vez.

  Arranca con `DVS_STORAGE_IMPL=fake` hasta tener el nodo real · cubre: REQ-11.1, D19 · hecho
  cuando: 5 nodos sanos, gateways en `:8081`..`:8085` y `import ray` falla dentro de la imagen
  (dep: J-08, J-11).
- [x] **J-14** ★ — **Inyector de fallos F2** (generalizar `experiments/faults.py` o crear
  `faults_native.py`):
  - Nota de la revisión de J-13: los procesos del contenedor corren como `dvs`, así que `tc` e
    `iptables` fallan con "Operation not permitted"; funcionan con `docker compose exec -u root`
    (el contenedor ya tiene `NET_ADMIN`). El `kill -9` por pidfile sí funciona como `dvs`.
  - `node-kill`, `node-pause`, `proc-kill` (storage o gateway de un nodo), `netem` (retraso y
    pérdida), `partition` por grupos + `heal` (iptables) y `native-delay` (CLI
    `python -m dvs.native.faults`, cliente del `Admin`);
  - **dos fallos simultáneos** en una sola orden;
  - registro en `faults.jsonl` y recuperación con espera de salud.

  Cubre: REQ-11.3, D19 · hecho cuando: cada tipo y un par doble probados contra el Compose con
  nodos falsos (dep: J-13).
  - Decidido en J-14 (`experiments/faults_native.py` y el cliente `python -m dvs.native.faults`):
    - módulo nuevo; el inyector de F1 no se toca, para que su evidencia se siga reproduciendo;
    - las particiones usan iptables `DROP` en los dos sentidos: el otro lado lo descubre por
      timeout, como con un cable cortado, sin un rechazo inmediato que no es realista;
    - más de 2 componentes caídos (nodo, proceso, o cada nodo fuera del grupo mayor de una
      partición) se rechazan salvo con `--beyond-tolerance`; netem y `native-delay` ralentizan,
      no cuentan;
    - objetivos por rol (`leader:sN`, `follower:sN`) resueltos con `/v1/admin/status` al aplicar.
  - Verificado contra el Compose (storage falso): node-kill, node-pause, proc-kill del storage del
    líder y de un gateway, partición 2|3 (desde n1: n2 responde, n3 y n5 dan timeout; el heal lo
    restablece), native-delay (búsqueda parcial marcada y luego completa) y un par simultáneo
    (aplicado con 62 ms de diferencia). **netem pendiente en Linux:** el núcleo de WSL2 de Docker
    Desktop no trae `sch_netem`; el inyector lo detecta y deshace lo aplicado.
  - Revisado en Linux con el nodo real (Ronald): `netem` funciona (200 ms y 5 % de pérdida en
    `eth0` de n2: una conexión n1 → n2 tarda 208 ms; la regla se quita al recuperar); partición
    2|3 (n1 no alcanza a n3; la mayoría elige líderes nuevos para los shards de n1 y n2, y las
    réplicas de la minoría se quedan en `pre_candidate` sin subir el término: pre-voto); pares
    `node-pause` + `proc-kill` de un gateway y `node-kill` + `native-delay`, aplicados con
    ~65 ms de diferencia; un tercer componente caído, rechazado (salida 2). Corregido:
    `failed_components` contaba solo el grupo más pequeño de una partición, así que
    `n1|n2|n3,n4,n5` (dos nodos aislados) contaba uno y dejaba añadir otro fallo sin
    `--beyond-tolerance`; ahora cuenta cada nodo fuera del grupo mayor (tests nuevos).

### 4.5 Bloque J-D — Verificación

- [x] **J-15** ★ — **Checker de historias** (antiguo T226). Comprueba:
  - las escrituras confirmadas nunca se pierden (lecturas finales `strong`);
  - RYW: con token siempre se ve la escritura;
  - no hay resurrecciones tras un delete;
  - no hay mezclas vector/metadatos (reutiliza el checker de E3);
  - mismo `request_id` → mismo token.
  - Decidido en J-15 (`experiments/history_checker.py`):
    - cada lectura se empareja con su escritura por el `seq`. La versión de un vector es la
      posición de la escritura que lo dejó, igual que su token;
    - el SDK registra en cada `get` su consistencia, su `min_seq` y el `seq` que vio. Además, un
      elemento fallido de un `batch` respondido ya no se anota como `ok`;
    - **todas** las lecturas `strong` se comprueban en tiempo real: deben ver lo confirmado antes
      de empezar. Se supone que todos los clientes están en un anfitrión con el mismo reloj
      monotónico;
    - RYW se comprueba en los `get` por id; las búsquedas quedan cubiertas por las pruebas del
      coordinador y de la réplica;
    - añadido por G4: dos escrituras distintas confirmadas en la misma posición de un shard
      (dos líderes a la vez); y las versiones "fantasma" que ninguna escritura dejó;
    - el checker de E3 cuenta aparte las lecturas fallidas (`skip_failed_reads`), porque en F2
      con fallos son normales.

  Las escrituras con resultado desconocido se tratan como "pudo aplicarse" · cubre: REQ-10.4,
  G1–G7 · hecho cuando: detecta cada violación inyectada en historias sintéticas.
- [x] **J-16** ★ — **Harness F2:**
  - `runner --target-kind native` y estado de los 5 nodos antes y después;
  - `durability_check` con el formato de A7;
  - **tiempo de failover por shard** (fallo → primera escritura aceptada) y **tiempo hasta
    `replica.ready`**;
  - elecciones contadas desde logs y `Status` (`raft.election_started`), renuncias de líderes
    sin mayoría (`raft.stepped_down` con `reason = check_quorum`) y truncados
    (`raft.truncated`): son la evidencia de RJ-07;
  - esqueleto de `experiments/campaign_f2.sh`.

  Cubre: REQ-7.4, REQ-10.3 · hecho cuando: una ejecución completa contra el Compose con nodos
  falsos genera `report.md` (dep: J-14, J-15).
  - Decidido en J-16 (`experiments/runner_native.py`, `experiments/campaign_f2.sh`):
    - runner aparte; el de F1 no cambia (los workloads solo ganan un `max_retries` opcional, 0
      por defecto) y el nativo usa el SDK con failover entre los 5 gateways;
    - G1 con una lectura `strong` final de cada id escrito y el checker de J-15 sobre todas las
      historias (además del `durability_check` de F1);
    - el tiempo hasta `replica.ready` se mide sondeando `/v1/admin/status` desde el anfitrión
      cada 0,2 s (mismo reloj que el fallo), justo tras las acciones de recuperación;
    - failover por shard: desde que **todos** los fallos están aplicados hasta la primera
      escritura que empezó después y se confirmó, medido con una sonda de escritura
      independiente por shard (incluye lo que tarda el cliente en abandonar un gateway que no
      responde);
    - la carga reintenta los elementos no confirmados con el mismo `request_id` (con Raft hay
      cambios de líder también durante la carga).
  - Verificado: con storage falso (gateway de n2 muerto + n4 pausado) y con el Raft real
    (storage del líder de s0 + nodo de un follower de s0): `report.md` completo, checker sin
    violaciones, 0 confirmadas perdidas; con el real, 9 elecciones, failover de 2,6 a 3,1 s en
    los 8 shards y réplicas listas 2,5 s tras recuperar.
  - **Hallazgos para las conjuntas:** elecciones espurias durante la carga (RJ-04: un seguidor
    deja de oír al líder más de 1 s con los 5 nodos compartiendo CPU) y líderes concentrados
    (n1 lideraba 7 de 8 shards; RJ-02 pide líderes repartidos).
  - Revisado en Linux con el nodo real (Ronald), tres entradas de `campaign_f2.sh`, cada una
    sobre un clúster nuevo:
    - `f2-e1-leader-follower` (`node-kill` del líder y de un seguidor de s0): la primera vez
      **falló**: una réplica se quedó atascada y el inyector esperó 180 s a un nodo sano. Era un
      fallo de seguridad del nodo (respuestas de un nodo contadas como de otro tras reutilizar
      Docker sus IP; corregido, ver R-11). Repetida con el arreglo: 0 violaciones del checker, 0
      confirmadas perdidas, failover de 1,9–2,1 s en los 5 shards cuyo líder cayó y réplicas
      listas 8 s después de recuperar;
    - `f2-e1-partition` (2|3, 15 s): 0 violaciones, 0 perdidas; los 7 líderes de la minoría
      renuncian por `check_quorum` en 1,1–1,5 s y la mayoría elige otros en 0,9–1,6 s; 4
      truncados al reparar. El failover que ve el cliente es de 5–7 s: un gateway que aún cree
      en el líder viejo espera el plazo de escritura entero (2 s), porque una partición con
      `DROP` no rechaza la conexión, y el SDK abandona el intento a los 2,5 s (dentro del techo
      de 10 s; a calibrar en RJ-04/RJ-07);
    - `f2-e2-netem` (200 ms en n2): 0 violaciones y 0 elecciones, pero `deadline_check` marca 21
      búsquedas por encima de 300 + 100 ms, **todas** por el gateway de n2: netem retrasa también
      el tramo cliente → gateway de ese nodo, que G8 supone sano. Para RJ-05: aplicar netem solo
      al tráfico entre nodos, o declararlo así en el análisis.
- [x] **J-17** — **Documentación operativa:** sección F2 de `docs/interfaces_internas.md` (los
  acuerdos tal como quedaron), README (cómo levantar y probar F2, aviso de terceros) y
  `ai_use.yaml` al día.
  - Decidido en J-17:
    - `docs/interfaces_internas.md` pasa a cubrir las dos fases: §1–§9 siguen igual y §10–§15
      describen la F2 (topología, arranque y supervisor, ganchos de fallos, logs, estado y
      ejecuciones), sin números de tarea ni etiquetas de acuerdo;
    - los eventos de log listados son los que el código emite (algunos más que en A8);
    - README completo: introducción y arquitectura de las dos fases, carpetas nuevas,
      limitaciones actuales de F2 y aviso de terceros de la imagen nativa (`python:3.12-slim`,
      `iproute2`, `iptables`, `procps`);
    - `ai_use.yaml`: mismas herramientas y verificaciones de F2 añadidas; las menciones al
      formato que ya había se conservan.
  - Arreglado de paso: `replication_lag` de `/v1/metrics` buscaba la réplica `primary` y en F2
    siempre daba 0; ahora cuenta desde el `leader` (test en `tests/unit/api/test_api.py`).
  - Al integrarse con RJ-01, RJ-02 y RJ-08 (ya en `main`): la documentación y el informe dicen
    que el storage real es el defecto, recogen `DVS_LOG_LEVEL` y `read.served`, citan la medida
    de J-06 de `experiments/fsync_cost.py` y no hablan de snapshots (J-07 descartada). La
    implementación propia de J-06 en WSL2 y la del snapshot de J-07 se retiraron sin fusionarse.
  - Pendiente: Ronald confirma las herramientas de IA que usó en F2. RJ-04 quita del README la
    limitación de plazos sin calibrar.

### 4.6 Informe (secciones de Josué)

- [x] **J-18** ★ — **§1 Servicio y garantías:** clientes, operaciones, garantías como historias
  observables, lo que **no** se garantiza, modelo de fallos y de confianza (amenazas) y la tabla
  safety / liveness / rendimiento.
  - Decidido en J-18: cada garantía (G1–G9) como historia, lo que el cliente nunca observa, por qué
    y su evidencia (tests y checkers con su ruta); las debilidades de seguridad se declaran (HTTP
    sin TLS, gRPC interno sin autenticar, ganchos `Admin` activos para la campaña); las filas de
    **rendimiento quedan pendientes de RJ-04**, que debe completarlas.
- [x] **J-19** ★ — **§2 Arquitectura sin Ray:**
  - diagrama de nodos, procesos y canales, con mensajes y timeouts de cada canal;
  - tabla "lo que hacía Ray → quién lo hace ahora";
  - capacidades que no se reconstruyen y por qué;
  - despliegue.
  - Decidido en J-19: diagrama en texto con cajas (se ve igual en GitHub y en el PDF); la tabla
    de plazos dice qué hace cada uno al vencer y deja los **valores pendientes de RJ-04**; la
    tabla de Ray parte del mapa de dependencias de F1 y señala dónde está cada mecanismo en el
    código; no se afirma un reparto de liderazgos (Raft elige; ver el hallazgo de J-16).
- [x] **J-20** ★ — Fichas **§3.1 cliente/SDK**, **§3.2 gateway**, **§3.6 almacenamiento
  persistente** y **§3.7 configuración/bootstrap**, más una nota sobre las herramientas de
  verificación (inyector y checker).
  - Decidido en J-20: mismo formato que las fichas de Ronald, con el parámetro de la configuración
    y su valor actual (RJ-04 los actualiza aquí y en §2.1); las herramientas de verificación
    van en un apartado breve (hoy §3.9); §3.6 incluye las dos declaraciones de la revisión de J-05.

---

## 5. Orden sugerido dentro de cada línea

- **Ronald:** R-01 → R-02 → R-03 → R-04 → R-05 → R-06 → R-07 → R-08 → R-09 (**HR**) → R-10 →
  R-11 → R-12 → R-13 → R-14 → R-15 → R-16. Las fichas R-17 y R-18 pueden escribirse en cuanto
  R-10 esté diseñado; R-19 al final.
- **Josué:** J-01 → **J-02 → J-03 → J-04** (desbloquea R-11 con tiempo de sobra) → J-05 → J-08 →
  J-09 → J-10 → J-11 → J-12 → J-13 → J-14 (**HJ**) → J-15 → J-16 → J-06/J-07 (P1) → J-17. J-18 y
  J-19 pueden escribirse desde ya: dependen del diseño, no del código.
- **Para la Entrega 2:** las secciones propias del informe (R-17 a R-19 y J-18 a J-20) deben
  estar en borrador con margen antes del 1 de enero, para dejar sitio a las conjuntas (RJ-08 a
  RJ-10).

---

## 6. Las únicas dependencias entre líneas

| Tarea | Usa | Por qué no bloquea |
|---|---|---|
| R-11 (proceso nodo) | J-02 (proto generado), J-03 (codec, incluidos los mensajes Raft), J-04 (config y `raft_ticks()`) | Son las primeras tareas de Josué y R-11 llega tras ocho tareas de Raft puro. Si aun así faltaran, Ronald genera el proto en local desde A3 sin versionarlo |
| J-03 y J-05 | `raft/messages.py`, `persistence/api.py` y `log_store_contract.py` (de Ronald) | **Ya están en el repo** (R-03 a R-05 hechas): Josué parte de ellos |
| — | Gateway, Compose, inyector, checker y harness de Josué | No usan nada de Ronald: trabajan contra el clúster falso |
| — | Raft, réplica y nodo de Ronald | No usan nada de Josué salvo lo de la primera fila: se prueban con la red simulada y la tienda en memoria |

---

## 7. Tareas conjuntas (al final: necesitan lo de los dos)

En este orden. Cada una la hacen **juntos** (los dos presentes o en un PR de los dos).

### 7.1 Integración

- [x] **RJ-01** ★ — **Persistencia real en el nodo:** `FileLogStore` (J-05) dentro del Raft de
  Ronald. Raft persiste antes de responder a un voto o a un AppendEntries, y el líder cuenta su
  propia copia solo después del `fsync` · hecho cuando: `kill -9` de un proceso nodo local en
  mitad de escrituras → al reiniciar recupera el log, se pone al día y hay **0 escrituras
  confirmadas perdidas** (checker J-15). Cubre: REQ-7.3, D10 (dep: R-15, J-05, J-15).

  Hecho en el Compose con el nodo real y no en local: el `kill -9` local ya lo cubre R-15, y así
  se prueban además el relanzamiento del supervisor y la recuperación desde el volumen.
  `experiments/rj01_kill9.sh`, evidencia en `experiments/results/f2/f2-rj01-kill9/`:
  - 4 clientes del SDK con failover entre los 5 gateways durante 60 s
    (`experiments/sdk_writers.py`: sobrescriben y borran ids propios y terminan con una lectura
    `strong` de cada id); a los 15 s, `kill -9` del storage de n1, que lideraba 4 de 8 shards;
  - **0 violaciones** del checker con 34 131 escrituras confirmadas, 25 de resultado desconocido
    (503 tras agotar los reintentos durante la elección) y 400 lecturas finales;
  - el supervisor lo relanzó: leyó 9 118 entradas del disco en 37 ms y sus 8 réplicas estaban
    listas 1,6 s después del `kill -9`; al final, en cada shard, alcanza el compromiso del líder;
  - `T_FAILOVER` visto por el cliente en los 4 shards afectados: 1,3–1,6 s (R-15 en local:
    1,1–1,5 s).

  Añadido como comprobación local, sin Docker: `tests/integration/native/test_crash_recovery.py`
  (`make test-native`). Cinco procesos nodo, el gateway nativo dentro del test y 2 clientes del
  SDK; `kill -9` del líder del shard 0 en mitad de escrituras y reinicio sobre el mismo
  directorio. Comprueba `recovered_entries` > 0, que el nodo aplica hasta el compromiso de cada
  líder y que su copia de cada id coincide con la lectura `strong` final, y el checker da 0
  violaciones. En Linux (contenedor), 5 de 5 en verde, 22–66 s. Con 4 clientes fallaba 1 de cada
  3 antes del `kill` por elecciones espurias de la CPU compartida (RJ-04), no por corrección.

  Revisión de lo que añadió Josué (Ronald): el test pasa 5 de 5 en el anfitrión (4–5 s, 0
  violaciones) y también con los tiempos de producción. Corregido de paso en los arneses:
  `LocalCluster.events()` devuelve los eventos en orden de `mono`, no de fichero (los ficheros se
  nombran por pid y un proceso reiniciado puede ordenarse antes: el test de reinicio de R-15
  tenía ese fallo latente); y `tests/integration/conftest.py` hacía `importorskip("ray")` a nivel
  de módulo, así que sin Ray `make test-native` no ejecutaba nada: ahora solo se ignoran los
  módulos de la Fase 1 (test que lo comprueba en `tests/unit/native/test_no_ray_needed.py`).
  Y `tests/unit/test_sdk_writers.py` cerraba la fase de carga a los 0,8 s, menos de lo que
  Windows tarda en rechazar una conexión a `127.0.0.1:1` (~2,1 s): ahora a los 3 s.
- [x] **RJ-02** ★ — **Nodo real en el Compose:** fuera el clúster falso. `make up-native` con 5
  nodos, líderes repartidos y todas las réplicas listas en `/v1/admin/status` (dep: RJ-01, J-13).

  `DVS_STORAGE_IMPL` vale `real` por defecto (Compose, supervisor, tests y README); `fake` sigue
  disponible para probar el gateway sin Raft. Arranque en frío sin la variable: 40 de 40 réplicas
  listas, un líder por shard en el término 1 (repartidos entre 3 nodos: lo decide qué réplica
  agota antes su temporizador), los 5 `/v1/health` en 200 y `import ray` falla en la imagen.
  Evidencia en `experiments/results/f2/f2-rj02-default/`. Además, contrato **sin cambios** en
  verde contra los 5 gateways (parte sin fallos de RJ-03, en `f2-rj03-contract/`).
- [x] **RJ-03** ★ — **Contrato sin cambios contra F2 (hito H4):** `make test-contract` contra cada
  gateway, más `-m faults` con `native-delay` sobre las 5 réplicas de un shard (parcial marcado y
  503 con `allow_partial=false`) (dep: RJ-02).

  Hecho con `experiments/rj03_contract.sh` (evidencia en `experiments/results/f2/f2-rj03-contract/`):
  en cada uno de los 5 gateways, con el nodo real, la suite sin cambios da 8 verdes antes y después
  del fallo, y con `native-delay` de 500 ms en las búsquedas de las 5 réplicas del shard 1 (inyector
  de J-14) los 2 `-m faults` pasan: parcial con `coverage` 0,875 y el shard 1 en `missing_shards`, y
  503 con `allow_partial=false`. **Hito H4 cumplido.**
- [x] **RJ-04** ★ — **Calibración de timeouts** con mediciones (R-16 y J-06): heartbeat, rango de
  elección, `attempt`, `write`, sondeo del gateway y S. Hecho cuando: **0 elecciones espurias**
  en carga normal sostenida y los valores justificados por escrito (D09, D11) (dep: RJ-02).
  Incluye recalibrar el objetivo de latencia de búsqueda (RNF-2 de la spec del contrato) en
  **búsquedas/s** según la capacidad medida: R-16 la situó en ~30–35/s con 100 000 vectores en
  local; por encima, parciales marcados dentro del plazo (F16).
  Al terminar, actualiza las filas de **rendimiento** de §1.6 del informe y la columna **Valor**
  de la tabla de plazos de §2.1 (hoy con las medidas de R-16 y RJ-01 y los valores actuales de la
  configuración), y quita del README la limitación de plazos sin calibrar.
  Entradas de RJ-05…RJ-07: (1) `timeouts_ms.map_cache_ttl` (2 s) retrasa el failover visto por el
  cliente cuando caen nodos enteros: en F2 el mapa es una lectura en memoria del seguimiento de
  líderes, y el camino de escritura (`coordinator/writes.py`) solo lo invalida con `not_leader`, no
  cuando el líder no responde; (2) en una partición, un gateway que aún cree en el líder aislado espera el plazo de
  escritura entero; (3) netem sobre un nodo retrasa también a su gateway (G8 lo supone sano).

  Hecho con `experiments/rj04_calibration.{sh,py}` (clúster nuevo por medición, carga una vez y
  mide durante un tiempo fijo), con los criterios fijados antes de medir; registro experimental en
  `experiments/results/f2/rj04-calibration/`:
  - **cambian dos valores, solo en F2:** `map_cache_ttl` 2000 → 0 (era la causa del failover de
    3,5–3,7 s de la clase E: el líder nuevo a +0,97 s, los gateways lo sabían a +1,87 s y la
    primera escritura entraba a +3,77 s; test con el clúster falso que falla con 2000) y
    `status_poll_ms` 1000 → 500 (+1,0 punto de CPU por nodo en reposo; 250 ms costaba +2,9). El
    acuerdo A2 gana una excepción declarada para los plazos calibrados aparte en F2;
  - **se quedan:** latido 100 ms, elección [1000, 2000), RPC 500 ms (0 elecciones en 10 min de
    carga sostenida, con la carga de la campaña y en la capacidad de búsqueda); `write` 2000 ms
    (p99,9 de 611 ms con netem de 200 ms en el líder); `attempt` 120 ms (< 2 % de *hedges* por
    debajo de la capacidad); S = 8 (S = 16 peor; S = 4 sin ventaja consistente);
  - **RNF-2** pasa a "hasta 25 búsquedas/s con 100 000 vectores, p99 ≤ 200 ms y sin parciales"
    (medido: 27,4/s con p99 167 ms; 22/s con 99 escrituras/s a la vez, p99 182 ms);
  - **validación:** las 12 ejecuciones de RJ-05…RJ-07 repetidas con estos valores y archivadas en
    lugar de las anteriores: 0 violaciones, 0 perdidas, cobertura completa; clase E de 3,5–3,7 s a
    1,6–1,9 s y partición de 3,4/2,8 s a 1,8/2,0 s; ninguna elección de más;
  - entrada (2): el plazo de escritura acota esa espera y se queda en 2 s por la medida con
    netem; con el sondeo más rápido, el failover de la partición ya es 1,8–2,0 s. Entrada (3):
    declarada en el registro (netem en un nodo es un "nodo lento" entero);
  - **declarado para la Fase 3:** por encima de la capacidad casi cada llamada a un shard lanza
    su *hedge* (7,2 por búsqueda con 8 clientes; acotado a uno por shard), sin romper G8 (F16/F17);
    y en la carga masiva por lotes los seguidores rechazan miles de `AppendEntries` enviados de
    forma optimista que llegan desordenados (ya pasaba; sin efecto en las garantías).

### 7.2 Dos fallos y recuperación (evidencia para el informe y la defensa)

- [x] **RJ-05** ★ — **Pares de fallos con carga y checker** (clases de §5.2 del informe):
  - 2 nodos;
  - líder y follower del mismo shard;
  - gateway + nodo;
  - proceso storage + otro nodo;
  - 2 gateways.

  Medir `T_FAILOVER`, cobertura de las búsquedas durante la ventana y escrituras confirmadas
  perdidas (debe ser 0). Cubre: REQ-7.1–7.3, REQ-7.5, REQ-7.7 (dep: RJ-04, J-16).

  Hecho antes de RJ-04, con los tiempos actuales, con `experiments/rj05_07.sh` (una ejecución del
  runner nativo por clase de §5.2, cada una sobre un clúster nuevo) y `experiments/rj_analysis.py`;
  evidencia en `experiments/results/f2/rj05-07-summary/` y `f2-rj05-*`. Las 8 ejecuciones (clases
  A–F; dos en E y en F): **0 violaciones del checker, 0 escrituras confirmadas perdidas y todas
  las búsquedas de la ventana con cobertura completa**. Failover de los shards que perdieron su
  líder: 1,3 s si cae el proceso storage (B, D), 1,6 s con proceso + nodo (F) y 3,5–3,7 s si caen
  dos nodos enteros (E); el resto de shards, < 0,3 s. Hallazgo para RJ-04: en E la elección tarda
  0,94 s, pero los gateways lo aprenden con el sondeo (1 s) y el coordinador sigue usando su copia
  del mapa hasta que caduca (`map_cache_ttl`, 2 s). **Repetidas tras RJ-04** (las 12 de RJ-05…RJ-07,
  con los tiempos calibrados, en lugar de las anteriores): E en 1,6–1,9 s; ver la nota de RJ-04.
  **Repetidas con el código final** (evidencia de la revisión de la fase: IP fijas y ReadIndex en
  los latidos), las 12: 0 violaciones, 0 perdidas y cobertura completa; los shards sin líder
  vuelven a escribir a 0,9–2,0 s (E: 1,9 y 2,0 s), el resto < 0,3 s, ninguna elección de más
  (`experiments/results/f2/rj05-07-summary/`). Ocho se repitieron una segunda vez porque el
  firmware del portátil congeló la máquina durante la primera pasada (detalle en ese README).
  **Repetidas una última vez**, las 12, tras el arreglo de la réplica «lista» antes de tiempo (R-10): 0
  violaciones, 0 perdidas y cobertura completa; 1,1–1,7 s, y 2,7 s en un shard de la clase E con un voto
  dividido (es la tanda que cita el informe).
- [x] **RJ-06** ★ — **Recuperación:** el nodo caído vuelve, se pone al día solo y queda listo; se
  mide el tiempo hasta `replica.ready` con el dataset grande · cubre: REQ-7.4 (dep: RJ-05).

  Con 100 000 vectores (unas 100 300 entradas por nodo), con el código final: `docker kill` del
  nodo que lideraba s0 durante 30 s de escrituras → al volver lee el log en 0,35 s y sus 8
  réplicas quedan listas y al día en 2,4 s (3,4 s desde `docker start`); `kill -9` de su storage →
  el supervisor lo relanza a los 1,1 s, lee el log en 0,32 s y sus réplicas están listas en 2,4 s.
  0 violaciones y 0 perdidas en las dos (`f2-rj06-*`).
- [x] **RJ-07** ★ — **Partición 2|3 + heal y líder zombi:** la minoría no confirma y sigue
  sirviendo `eventual`; el líder aislado renuncia solo (`raft.stepped_down` con
  `check_quorum`); tras el heal, sus entradas no confirmadas se truncan (`raft.truncated`) y
  ninguna réplica aislada provoca una elección al volver (pre-voto: 0 `raft.election_started`
  en el lado sano tras el heal) · cubre: REQ-7.5, REQ-7.6 (dep: RJ-05).

  Dos particiones de 15 s (`n1,n2|n3,n4,n5` y `n4,n5|n1,n2,n3`, con 6 y 4 líderes aislados),
  con el código final y una sonda que lee por un gateway de la minoría
  (`experiments/partition_probe.py`): los líderes aislados renuncian por `check_quorum` a
  0,8–1,3 s y la mayoría elige otros a 0,8–1,3 s; la minoría no confirma nada y hace 0 elecciones
  (solo pre-votos); por la minoría, `strong` da 503 las 304 veces (el líder zombi nunca sirve
  datos atrasados), `eventual` responde siempre y las 801 búsquedas tienen cobertura completa;
  tras el heal, 5 truncados en 0,10–0,84 s y 0 elecciones; failover visto por el cliente 1,9 s en las
  dos; checker 0 violaciones, 0 perdidas (`f2-rj07-*`).

  **Corregido de paso:** en la primera tanda algunos enlaces tardaban 11 s en volver tras el heal
  (la conexión TCP sobrevivía al `DROP` y TCP retransmitía tarde), y con ellos los truncados y la
  puesta al día. Se activó keepalive HTTP/2 en los canales gRPC (`CHANNEL_OPTIONS`, ping cada 1 s;
  el servidor lo admite con `SERVER_OPTIONS`; test que falla sin ello) y se repitieron las 12
  ejecuciones: truncados en < 1 s y failover de la partición de 7 s a 3 s.

- [x] **RJ-14** ★ — **Lecturas en los tres niveles durante los fallos** (G5–G7). Hasta ahora, en los
  experimentos del Compose el checker no recibió ninguna lectura `read_your_writes`, y las `strong`
  que respondieron son todas finales, sin fallo activo: bajo fallos, G6 y G7 se apoyan en tests, en
  los 503 de RJ-07 y en las búsquedas de RJ-09. Una sonda de lecturas en el runner, sobre los mismos
  ids que la sonda de escritura, con tres ejecuciones (caída del líder, dos nodos, partición 2|3) ·
  hecho cuando: el checker recibe lecturas de los tres niveles **iniciadas durante el fallo**, con 0
  violaciones, y §1.3 y §5.4 del informe citan esa evidencia · cubre: REQ-7.3, REQ-7.6 (dep: RJ-07).
  - Predicción, escrita antes de medir:
    [`fase3_verificacion/05_predicciones_linea_r.md`](fase3_verificacion/05_predicciones_linea_r.md)
    (F11/P5, "también con fallos", y la sección RJ-14, más fina).
  - Hecho: `--probe-reads` en `experiments/runner_native.py`, `experiments/rj14_reads_under_faults.sh` y
    `rj_analysis reads`; registro en `experiments/results/f2/rj14-reads/`. 0 violaciones y 0 perdidas en
    las tres. Con el fallo activo, el checker recibió 1 024 lecturas `eventual`, 841
    `read_your_writes` y 788 `strong` respondidas (663, 523 y 472 en shards sin líder). Por la minoría,
    `strong` dio 503 las 190 veces, 8 de ellas ante un líder que aún se creía líder. (Cifras de la
    segunda tanda, con el código final; la primera dio 2 763 lecturas y también 0 violaciones.)
  - Decidido: cuentan las lecturas **respondidas** entre que el fallo está puesto y que empieza la
    recuperación; la sonda no reintenta y usa un cliente por nivel; y se cuentan las versiones que ninguna
    escritura confirmada explica (0), porque `phantom` no puede saltar en un id tras una escritura suya de
    resultado desconocido.
  - Una predicción falló en las dos tandas por 0,1–0,2 s: `strong` volvió a 2,3–2,5 s en dos shards de la
    partición (máximo previsto, 2,3 s), porque el turno del lector pasó por los dos gateways de la
    minoría. Los gateways de la mayoría conocían al líder nuevo a 1,9 s.

### 7.3 Informe y Entrega 2

- [x] **RJ-08** ★ — **Informe §4 de extremo a extremo** (un upsert y una búsqueda RYW con filtro)
  con **traza real** de logs JSON ordenada por `term`/`seq`/`query_id` (dep: RJ-02).

  Decidido en RJ-08: el `query_id` no llegaba a los logs del storage (la réplica no registraba
  lecturas) y la traza de una búsqueda se quedaba en el `search.done` del gateway, contra REQ-10.1.
  Se amplió A8: evento `read.served` del storage a nivel DEBUG (activado con `DVS_LOG_LEVEL`, A6),
  `query_id` en `search.stale_redirect` y `search.leader_retry`, y un resumen por shard en
  `search.done`. Traza con `experiments/rj08_trace.sh` (evidencia en
  `experiments/results/f2/f2-rj08-trace/`): se ve `write.committed` en `seq 13` del shard 3, la
  réplica seguidora que responde `stale` (12 < 13) sin esperar, la redirección al líder y la
  respuesta completa con `redirects = 1`; escritura en 8,5 ms y búsqueda en 11 ms.
- [x] **RJ-09** ★ — **Informe §5.3–5.5:** el par representativo (nodo con el líder del shard + otro
  nodo) traza a traza, con lo que ve el cliente, cómo se comprueba y qué pasa con más de 2 fallos,
  con la evidencia de RJ-05 y RJ-06. **Corte:** si a pocos días de la entrega RJ-05 no está, se
  usa la evidencia de R-15 (5 nodos locales), se declara así y se completa para la defensa
  (dep: R-18, RJ-05).
  - Decidido en RJ-09:
    - §5.3 con un experimento propio en el Compose real (`experiments/rj09_pair_trace.{sh,py}`,
      `tests/unit/test_rj09_pair_trace.py`): la pareja de la sección 4 (upsert + búsqueda RYW con
      filtro en el shard 3) cada 0,25 s con el SDK y los 5 gateways, mientras caen el líder de `s3`
      y otro nodo; una sonda de escritura (cada 0,1 s, sin reintentos, por un gateway vivo) mide la
      disponibilidad aparte del failover del cliente; si el upsert falla, la búsqueda va con el
      último token. §5.5 con el mismo experimento y 3 nodos (`--beyond-tolerance`);
    - un solo reloj: muertes y arranques por los eventos `kill` (SIGKILL) y `start` de Docker
      escuchados en directo (`die` llega 0,6-1,3 s tarde), logs, y el cliente movido con el desfase
      de Cristian (±0,16 s);
    - medido: líder nuevo a 1,31 s, primer `write.committed` a 1,73 s, la sonda escribe de nuevo a
      1,78 s, réplicas reiniciadas listas a 20,15 s, 0 violaciones del checker; con 3 nodos, ninguna
      escritura confirmada en 20 s, búsquedas servidas y 0 violaciones;
    - el retraso de Windows (~2 s por conexión rechazada a un gateway muerto) se declara aparte: el
      cliente con los 5 gateways volvió a escribir a 5,46 s.
  - Arreglado de paso (lo destapó el experimento de 3 nodos; tests en
    `tests/unit/native/leaders/test_leaders.py` y `tests/unit/native/transport/test_grpc_transport.py`):
    - el sondeo de líderes del gateway moría con la cancelación de una llamada ajena (el
      transporte cerraba de golpe el canal de una llamada mal dirigida): un gateway creyó líder a un
      nodo muerto 10 s. Ahora el canal viejo se cierra en segundo plano (`RETIRE_GRACE_S`) y el
      sondeo solo se para si se cancela su tarea;
    - gRPC solo re-resolvía el DNS cada 30 s: el líder tardó ~9 s en ver nodos reiniciados con
      otra IP. `grpc.dns_min_time_between_resolutions_ms` = 1000 en `CHANNEL_OPTIONS`; repetido: < 0,6 s.
  - Repetido en Linux por Ronald en la revisión (`f2-rj09-pair-linux`, `f2-rj09-three-linux`): par
    con hueco de la sonda de 1,70 s y el cliente con los 5 gateways de vuelta a 1,32 s (el 5,46 s
    era de Windows); tres nodos con 66/66 búsquedas completas y 0 violaciones en los dos.
- [x] **RJ-10** ★ — **Revisión cruzada** (antiguo T236): cada uno revisa las secciones del otro.
  Cada afirmación debe apuntar a un test, un experimento o una línea de código. Además: el
  checklist de [`informe_arquitectura/README.md`](informe_arquitectura/README.md), el aviso de
  terceros y la exportación a un solo documento (PDF si se pide) (dep: R-17–R-19, J-18–J-20,
  RJ-08, RJ-09).
  - Hecho por Josué (2026-12-18):
    - revisión de las secciones de Ronald (§3.3–3.5, §4, §5.1–5.2, §6) y del informe entero con
      un chequeo mecánico: las 181 referencias (rutas, enlaces, tests `archivo::test`, objetivos
      `make`, módulos `python -m`) existen; corregido un valor desfasado tras RJ-04 (§4: sondeo
      cada 0,5 s, no cada segundo) y las citas de decisiones del pre-voto (D05);
    - checklist del informe: las 5 secciones y el anexo completos, los 17 temas de la
      metodología con fila en §6, diagramas de cajas sin logos, todas las clases de pares (§5.2);
    - aviso de terceros: `07_referencias_y_terceros.md` (Raft y la tesis de Ongaro, *The Tail at
      Scale*, Cristian, sistemas de comparación, software y licencias, uso de IA);
    - documento único: `informe_completo.md` con `python -m tools.build_report` (portada, índice,
      secciones en orden; `tests/unit/test_build_report.py` falla si queda desactualizado).
  - Revisión de las secciones de Josué (§1, §2, §3.1, §3.2, §3.6, §3.7, §3.9, §5.3–5.5, §B), cifra a
    cifra contra el código, la configuración desplegada y la evidencia (2026-12-18). Cuadran los
    plazos y límites (`config.native.yaml`, `RetryPolicy`/`FailoverPolicy` del SDK, supervisor,
    opciones de los canales gRPC), las pruebas citadas y los tiempos de RJ-05..07 y RJ-09.
    Corregido:
    - §2.1: las esperas del SDK ante 503 suman como mucho 0,35 s (decía ~0,3 s);
    - §2.1: las "2 de 8 ejecuciones con una elección de más" eran de antes de RJ-04 (con los
      valores finales, 0 de 8);
    - §5.4: réplicas listas 0,65 s y 1,38 s tras arrancar su storage (decía 0,6-1,7 s, que
      mezclaba el primer arranque con la última réplica lista);
    - §5.5: la negativa a escribir sin mayoría es D05; los parciales marcados, D09.

- [x] **RJ-11** ★ — **ENTREGA 2:** issue en GitHub con tema, nombre completo y grupo de cada uno y
  enlace (dep: RJ-10, RJ-13).
  - Publicado: [matcom/distributed-systems-2026, issue 28](https://github.com/matcom/distributed-systems-2026/issues/28), con los
    enlaces **al tag** `v2-native`: el árbol del repositorio y el informe en un solo documento
    (`docs/informe_arquitectura/informe_completo.md`). El de la Entrega 1 sigue aparte. Desde ahora el tag
    no se mueve: los enlaces de la entrega dependen de él.

### 7.4 Cierre de la fase

- [x] **RJ-12** ★ — **Ensayo cruzado:** cada uno explica y **modifica** una pieza pequeña del otro
  (p. ej. Josué cambia el rango de elección y predice el efecto; Ronald añade un tipo de fallo al
  inyector). Se registra en `fase3_verificacion/04_preparacion_defensa.md` §Ensayos.
  - Hecha la parte de Josué (2026-12-18): cambió el rango de elección del núcleo Raft de Ronald a
    `[2000, 4000)` ms, predijo el efecto (pre-voto de media a 2,5 s por ser el mínimo de 3
    plazos aleatorios; hueco de escrituras ~3,0 s; seguridad igual) y lo midió con el par
    representativo de §5.3: pre-voto a 1,99 s, hueco de 2,46 s, 0 violaciones
    (`experiments/results/f2/f2-rj12-election-2-4s/`; registrado en
    `fase3_verificacion/04_preparacion_defensa.md` §Ensayos). La configuración se restauró.
  - Hecha la pieza de Josué (2026-12-18; Ronald la revisa y la explica en la defensa): tipo de
    fallo nuevo `proc-pause` en el inyector (`SIGSTOP`/`SIGCONT` por pidfile: un proceso
    congelado, ni muerto ni respondiendo; tests en `tests/unit/test_faults_native.py`), predicción
    escrita antes de medir y dos ejecuciones con el storage del líder de `s0` congelado 10 s
    (`experiments/results/f2/rj12-proc-pause/`):
    - se cumplió el mecanismo: elecciones solo en sus shards, las escrituras al líder congelado
      agotan el plazo y dan 504 (no 503), el reintento recibe el mismo token por deduplicación, el
      líder zombi se baja por término mayor al despertar sin provocar elecciones; 0 violaciones;
    - failover de 2,59 s con 2 clientes (predicho ~2-2,5 s); 3,8-4,3 s con 8, porque el anfitrión
      saturado retrasó el 504 más allá del plazo de 2,5 s de la sonda, que dio por caído un gateway
      vivo (el plazo del cliente tiene que superar el de escritura más la cola);
    - no evaluable en Docker Desktop: las búsquedas (parciales ya antes del fallo); hubo elecciones
      durante la carga por la concentración de líderes en `n1`. Repetido en Linux con dos nodos
      congelados en la evidencia final de la revisión (`f2-pause-pair`,
      `experiments/results/f2/review-final/`): líderes nuevos a 0,9–1,2 s, escrituras de nuevo a
      2,6–7,8 s, líderes viejos bajados en 0,1 s como mucho al despertar, 0 violaciones y búsquedas
      completas fuera de la pausa; y con carga de búsquedas en la Fase 3
      (R3-08).
  - Hecha la parte de Ronald (2026-12-19): parámetro `scope` de `netem` en el inyector de Josué
    (`scope=cluster`: retrasa todo lo que sale del nodo salvo las respuestas de su gateway a los
    clientes; cola `prio`, `netem` en una banda y filtro `u32` para `sport 8080`; un parámetro
    desconocido se rechaza), con la predicción escrita antes de medir y el escenario de J-16
    (`netem` de 200 ms en n2, búsquedas de 8 clientes) con `scope=all` y con `scope=cluster`:
    23 búsquedas por encima de 400 ms, todas por el gateway de n2, frente a 0; 0 elecciones y
    checker limpio en las dos. No previsto: 5 parciales marcados por n2 en cada una (el *hedge*
    hacia otra réplica remota no puede volver antes de 320 ms). Resuelve la entrada (3) de RJ-04
    (`experiments/results/f2/rj12-netem-cluster/`; §Ensayos de `04_preparacion_defensa.md`).

- [x] **RJ-13** — **Cierre de la Fase 2:** `make check`, `make test-native`, contrato contra F1 y
  F2, tag `v2-native`, `.sdd/README.md` al día. La Fase 3 (campaña completa, análisis de
  garantías, comparación Ray/nativo y defensa) se planifica aparte a partir de aquí: en
  [`PLAN_FASE3.md`](PLAN_FASE3.md).
  - Hecho (2026-12-18; evidencia en `experiments/results/f2/f2-rj13-closure/`):
    - en un contenedor Linux sobre Docker Desktop (la imagen nativa con las herramientas de
      desarrollo): ruff, mypy estricto y los tests unitarios (792 pasan); `make test-native` 7/7,
      también en Windows;
    - contrato sin cambios contra los 5 gateways nativos (F2) y contra el gateway Ray (F1): 8
      pasan y 2 se saltan en cada uno (los de resultados parciales, que necesitan un shard caído
      preparado: los cubrieron RJ-03 en F2 y la campaña de F1);
    - `.sdd/README.md` al día.
  - Hecho en la máquina Linux de Ronald (2026-12-19, sobre `main` tras fusionar este trabajo;
    `experiments/results/f2/f2-rj13-closure/linux-host/`): `make check` (793), `make test-native`
    (7/7), `make test-integration` de F1 (19), `make test-raft-long` (500 semillas) y el contrato
    sin cambios contra los 5 gateways nativos (8 pasan y 2 se saltan en cada uno).
  - Repetido sobre `f5e569d` después de la revisión de la fase y de RJ-14. La revisión previa a mover el tag
    encontró entonces la réplica «lista» antes de tiempo (nota en R-10;
    `experiments/results/f2/restart-all/`): se arregló en `src/dvs/native/replica.py` y se repitió toda la
    evidencia final.
  - **Sobre el código que se entrega** (`af9c9d4` de `main`, árbol limpio, con el arreglo y su evidencia):
    `make check` (814), `make test-native` (7/7), `make test-raft-long` (500 semillas), `make
    test-integration` de F1 (19) y el contrato sin cambios contra los 5 gateways nativos (8 pasan y 2 se
    saltan en cada uno); `experiments/results/f2/f2-rj13-closure/v2-native/`. El contrato contra F1 sigue
    valiendo: desde su última ejecución no cambió nada de lo que usa la Fase 1.
  - Tag `v2-native` (anotado): en el commit de `main` que añade a `af9c9d4` esta evidencia, solo ficheros de
    documentación y resultados. Sustituye a un primer tag en `dfe4b49`, anterior al arreglo, que se movió
    antes de publicar la entrega. Los cambios de código de la Fase 3 entran en `main` después de este tag.

---

## 8. Cobertura

### 8.1 Criterios de evaluación de la Fase 2 (50 %)

| Criterio (peso) | Tareas |
|---|---|
| Arquitectura y justificación (10 %) | R-19, J-18, J-19, R-17, J-20, RJ-10 |
| Corrección funcional (15 %) | R-10, R-12, J-03, J-09–J-11, RJ-03 |
| Corrección distribuida (10 %) | R-04–R-09, R-15, RJ-01, RJ-07 |
| Fallo y recuperación (10 %) | R-10 (listo), J-05, J-12, J-14, RJ-05, RJ-06 |
| Testing y observabilidad (5 %) | R-06, R-07, R-13, J-05 (crash tests), J-15, J-16 |

### 8.2 Decisiones arquitectónicas que pide la metodología

| Decisión | Dónde se implementa | Dónde se explica |
|---|---|---|
| Comunicación | J-02, J-09, R-11 | J-19 |
| Identidad | A1, R-11 (`incarnation`), J-03 | J-20 |
| Descubrimiento / bootstrap | J-04, J-10 | J-20 (§3.7) |
| Membresía | Estática (A2) + líder por Raft (R-04) | R-19 (por qué sin gossip) |
| Propiedad del estado | R-10 | R-17 |
| Durabilidad | J-05, RJ-01 | J-20 (§3.6) |
| Replicación | R-05 | R-17 |
| Consistencia | R-09, R-10 | J-18 |
| Reintentos y duplicados | R-10 (dedup), J-12 | J-18, J-20 |
| Detección de fallos | R-04 (timeout de elección), J-10 (sospecha local) | R-17, J-20 |
| Partición | R-06, RJ-07 | R-18 |
| Recuperación | R-10 (listo), RJ-06 | RJ-09 |
| Reconciliación | R-05 (truncado) | R-17 |
| Scheduling | Placement estático (A1) | R-19 (por qué no hace falta) |
| Backpressure | R-11 (colas), API existente (admisión) | J-20 |
| Observabilidad | R-13, J-16 | J-19 |
| Seguridad | API existente (HU-9), red interna confiable (declarado) | J-18 |

### 8.3 Requisitos de la Fase 2 (HU-7) en la spec

| Requisito | Tareas |
|---|---|
| REQ-7.1 cobertura completa con ≤ 2 caídos | J-09/J-10 (hedge y failover de réplica), RJ-05 |
| REQ-7.2 escrituras tras `T_FAILOVER` | R-02 (C1), R-04, J-10, RJ-05 |
| REQ-7.3 ninguna confirmada perdida | R-05, J-05, RJ-01, J-15, RJ-05 |
| REQ-7.4 reincorporación automática y medida | R-10, J-13 (supervisor), J-16, RJ-06 |
| REQ-7.5 sin split-brain | R-04, R-07, RJ-07 |
| REQ-7.6 la minoría no confirma | R-06, RJ-07 |
| REQ-7.7 failover de punto de entrada | J-12, RJ-05 |

---

## 9. Riesgos y recortes

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Raft con un bug de safety | Muy alto | Red simulada determinista, checker de invariantes en cada paso, fuzz con muchas semillas y una mutación deliberada que el checker debe detectar (R-06, R-07) |
| Elecciones espurias en Docker/Python (GC, CPU compartida, búsquedas en el bucle) | Alto | Máquina de estados fuera del bucle asyncio (R-10), rango de elección amplio (1–2 s) y calibración medida (RJ-04) |
| `fsync` lento en el volumen | Medio | Medirlo (J-06); un `fsync` por lote de entradas (A5); *group commit* si hace falta |
| La integración (RJ-01, RJ-02) llega tarde para el informe | Alto | Las secciones propias se escriben desde el diseño; §4 y §5 tienen corte (RJ-09) con la evidencia de R-15 |
| Muchos mensajes con S = 8 grupos × 5 réplicas | Medio | Medir (R-16); bajar S o agrupar AppendEntries por par de nodos |
| Red lenta en la máquina de Ronald | Bajo | Código del proto versionado (J-02) e imagen offline (J-13) |

**Orden de recorte** si falta tiempo, de lo primero que se quita a lo último: J-07 (snapshot) →
J-06 (*group commit*) → R-16 (agrupar AppendEntries) → reintento con pista en lecturas `strong`
(parte de J-10) → J-17. Las tareas ★ no se recortan.
