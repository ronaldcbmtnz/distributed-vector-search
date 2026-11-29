# Arquitectura de la Fase 1 (sobre Ray)

> ✅ **Completo.** **Qué pide la metodología:** un diagrama con los **componentes
> lógicos de la aplicación** y los **componentes relevantes del runtime Ray** de los que
> dependen.

## 1. Vista general

```
  Clientes: SDK / CLI (dvs), tests de contrato, curl
        │ HTTP/JSON · Authorization: Bearer <api_key>
        ▼
  ┌──────────── contenedor gateway (driver de Ray por Ray Client) ─────────────┐
  │ API REST (FastAPI): auth · admisión/rate limit · validación · query_id      │
  │ Coordinador: router (sospecha local) · scatter-gather (plazo, hedge,         │
  │              parciales) · merge top-k · escrituras por shard · caché del mapa │
  │ RayShardTransport: .remote() + asyncio.wait_for + ray.cancel                 │
  └───────────────┬──────────────────────────────────────────────────────────────┘
                  │ gRPC de Ray Client (ray://ray-head:10001)
                  ▼
  ┌──────────── contenedor ray-head (0 CPU) ─────────────┐
  │ GCS: directorio de actores con nombre, nodos, PGs     │
  │ Proxy de Ray Client · dashboard :8265                  │
  │ Actor Catalog (fijado al head): crea y coloca réplicas,│
  │   elige primarios, publica el ShardMap                 │
  └───────────────┬──────────────────────────────────────┘
                  │ llamadas a actores (core worker ↔ raylet, gRPC interno de Ray)
     ┌────────────┼──────────────────────────┬──────────────────────────┐
     ▼            ▼                          ▼                          │
  ┌ ray-worker-1 ┐                 ┌ ray-worker-2 ┐           ┌ ray-worker-3 ┐
  │ raylet       │                 │ raylet       │           │ raylet       │
  │ s0/rA s1/rB  │  ◄── replicate ─┤ s0/rB s1/rC  │ ─────────►│ s0/rC s1/rA  │
  │ s2/rC s3/rA  │  (+ commit_seq) │ s2/rA s3/rB  │           │ s2/rB s3/rC  │
  │ (1 proceso   │  un bombeo por  │              │           │              │
  │  por réplica)│  backup         │              │           │              │
  └──────────────┘                 └──────────────┘           └──────────────┘
  Placement group STRICT_SPREAD por shard: sus 3 réplicas siempre en 3 workers distintos.
  Volumen ./runs montado en todos los contenedores: logs JSON de cada proceso.
```

- **S = 4** shards, **RF = 3** réplicas por shard (12 actores `ShardReplica`, cada uno un
  proceso worker de Ray) y **W = 2** (el primario cuenta).
- El gateway **no** es un nodo Ray: se conecta como driver remoto a través del proxy de Ray
  Client del head. Por eso el head es una dependencia de entrada del gateway.

## 2. Componentes lógicos (nuestro código)

| Componente | Responsabilidad | Estado | Implementado como |
|---|---|---|---|
| API REST | Autenticar (sha256 de la clave), autorizar por colección, admitir (semáforos sin espera → 429), limitar la tasa por clave, validar entradas, asignar `query_id`, traducir errores al contrato | Ninguno (contadores de métricas) | FastAPI en el gateway (`api/`) |
| Coordinador | Elegir réplica por nivel de consistencia; scatter-gather con plazo global, timeout por intento y un hedge; parciales marcados; merge `(distancia, id)`; agrupar escrituras por shard | Caché del `ShardMap` (TTL 2 s; cada consulta con timeout de 1 s; si el `Catalog` falla o no contesta, sigue con el último mapa y nadie espera en cola tras el refresco) y sospecha local por réplica (TTL 2 s) | Python puro en el gateway (`coordinator/`), sin Ray |
| Transporte | Llamar a métodos de réplica con timeout; cancelar lo que vence; traducir los errores de Ray a errores de transporte | Handles de actores (se conservan durante reinicios) | `ray_impl/transport.py` |
| `Catalog` | Crear un placement group y 3 réplicas por shard, elegir primarios equilibrando nodos, configurar roles y peers, publicar el mapa | `ShardMap` versionado (en memoria) | Actor con nombre, `detached`, fijado al head (`catalog_actor.py`) |
| `ShardReplica` (primario) | Deduplicar por `(colección, id, request_id)`, asignar `seq`, mantener al día a cada backup con un bombeo propio, confirmar cuando hay W copias del prefijo, aplicar y responder con el token `{shard, seq}` | `ShardCore` + `PrimaryLog` (log retenido hasta que todos los backups lo tienen, `match` por backup) + tabla de peticiones en vuelo | Actor async con nombre (`shard_actor.py`) |
| `ShardReplica` (backup) | Guardar entradas por `seq` aunque lleguen desordenadas, aplicar solo el prefijo confirmado, servir lecturas `eventual` y responder `stale` si no alcanza el token | `ShardCore` + `BackupLog` | Ídem |
| `ShardCore` | Lógica pura del shard: índice exacto, metadatos, filtros, dedup, aplicación determinista | Vectores (NumPy), metadatos, `applied_seq`, tabla de dedup | Librería sin red (`core/`), se reutiliza en F2 |

## 3. Componentes de Ray de los que dependemos

| Componente de Ray | Qué hace por nosotros | Dónde se ve |
|---|---|---|
| GCS (head) | Directorio de actores con nombre, registro de nodos, placement groups | `ray.get_actor(...)` en `transport.py`; `get_if_exists=True` en `catalog_actor.py` |
| Placement groups + raylets | Colocar las 3 réplicas de cada shard en nodos distintos; arrancar un proceso por actor | `placement_group(..., strategy="STRICT_SPREAD")` y `PlacementGroupSchedulingStrategy` en `catalog_actor.py` |
| Recursos lógicos | Mantener el `Catalog` en el head (`node:__internal_head__`) y las réplicas fuera (`--num-cpus=0` en el head) | `bootstrap.py`, `docker-compose.yml` |
| Core worker | Serializar argumentos (pickle), enviar llamadas, devolver `ObjectRef` que se pueden `await` | `.remote()` en `transport.py` y `shard_actor.py` |
| Ray Client | Que el gateway, fuera del clúster, actúe como driver | `DVS_RAY_ADDRESS=ray://ray-head:10001` |
| Cancelación | Detener de verdad una llamada remota cuyo resultado ya no interesa | `ray.cancel(ref)` en `transport.py`, en un hilo: con Ray Client es una llamada bloqueante al head |
| Backpressure por handle | Rechazar al enviar si hay más de 1000 llamadas pendientes (`PendingCallsLimitExceeded`) | `max_pending_calls` → `ReplicaOverloaded` en el gateway; en el primario, solo retrasa a ese backup |
| Supervisión de actores | Reiniciar un actor muerto (**con estado vacío**) si `max_restarts > 0` | `was_current_actor_reconstructed` → réplica no lista |

Lo que Ray **no** hace por nosotros, y por eso es código nuestro desde la Fase 1:
- ordenar las escrituras (Ray no respeta el orden de llamada en actores async);
- replicar y decidir cuándo una escritura está confirmada;
- deduplicar;
- plazos, hedge y parciales;
- detectar que una réplica reiniciada está vacía.

## 4. Flujo de una búsqueda

`POST /v1/collections/demo/search` con `k = 10`, `consistency = eventual` y `deadline_ms = 300`:

1. **API.** Comprueba la clave y el permiso `read` sobre `demo` (401 / 403), toma un hueco del
   semáforo de búsquedas (si no hay, 429 `overloaded`) y valida vector, `k`, filtro y plazo
   (400 `invalid_argument`). Asigna `query_id`.
2. **Mapa.** El coordinador toma el `ShardMap` de su caché; solo lo pide al `Catalog` si
   caducó.
3. **Scatter.** Lanza en paralelo una tarea por shard, todas con el mismo plazo global. Para
   cada shard el router ordena las réplicas:
   - `eventual`: round-robin sobre las no sospechosas.
   - `read_your_writes`: lo mismo, pero una respuesta `stale` redirige al primario.
   - `strong`: solo el primario.
4. **Intento y hedge.** Cada intento es `replica.search.remote(req)` esperado con
   `asyncio.wait_for`. Si en 120 ms no hay respuesta, se lanza **un** hedge a la siguiente
   réplica y gana la primera respuesta.
   - `unserved` (réplica no lista) o una réplica muerta → la siguiente réplica.
   - Un timeout marca la réplica como sospechosa durante 2 s.
5. **En la réplica.**
   - Si está reconstruida y vacía (`ready = false`): responde `unserved`.
   - Si `applied_seq < min_seq`: responde `stale`, sin esperar.
   - Si no, `ShardCore.search`: pre-filtra por metadatos y calcula el top-k exacto en float64
     con desempate `(distancia, id)`.
6. **Gather.** Al llegar todas las respuestas, o al vencer el plazo, se cancelan las llamadas
   pendientes con `ray.cancel`.
   - Los shards sin respuesta quedan en `missing_shards` con su motivo.
   - Si faltan shards y `allow_partial = false`: 503 `unavailable`.
7. **Merge.** `merge_topk` fusiona por `(distancia, id)` y la respuesta lleva:
   - `partial` y `coverage`;
   - `consistency`;
   - y, por shard, la réplica que respondió, su estado, su latencia y su `applied_seq`.

## 5. Flujo de una escritura

`PUT /v1/collections/demo/vectors/doc-42` con `request_id = r1`:

1. **API.** Autentica, autoriza `write`, admite, valida y calcula la huella canónica de la
   operación (JSON ordenado + bytes del vector).
2. **Enrutado.** `shard_for("demo", "doc-42") = blake2b % 4`, por ejemplo s2. El coordinador
   envía la operación al **primario** de s2 según el mapa.
3. **Primario, sin `await` entre estos pasos**, así que es atómico en su bucle de eventos:
   - Si `r1` ya se aplicó, devuelve el resultado original, con el mismo token.
   - Si `r1` está en vuelo, espera el mismo resultado.
   - Si `r1` llega con otra huella: 409 `idempotency_conflict`.
   - Si no, `PrimaryLog` le asigna `seq = n`.
4. **Replicación.** Se despierta el **bombeo** de cada backup: una tarea del primario por
   backup.
   - Cada llamada lleva `replicate(entradas desde su prefijo, commit_seq)`.
   - Hay una sola llamada en vuelo por backup, con timeout de 2 s, y todo va dentro de un
     `try`.
   - Cada backup guarda las entradas en su `BackupLog` (aunque lleguen desordenadas o
     duplicadas) y contesta con los `seq` que guarda y con su **prefijo contiguo**.
   - Si una llamada falla (timeout, actor muerto, handle saturado), solo se retrasa ese
     backup: se reintenta con espera creciente y se reenvía desde su prefijo. Un backup que
     perdió entradas se pone al día solo, sin escrituras nuevas, como el `nextIndex` de Raft.
   - El log se libera cuando todos los backups lo tienen. Un backup que se queda más de
     50 000 entradas atrás deja de alimentarse, para que la memoria siga acotada.
5. **Confirmación.** Con W = 2 copias (primario + 1 backup) de todo el prefijo hasta `n`, el
   primario:
   - avanza `commit_seq`;
   - **aplica** la entrada en su `ShardCore` y guarda el resultado en la tabla de dedup;
   - responde 200 con `token {shard: 2, seq: n}`.
6. **Aviso a los backups.** El nuevo `commit_seq` viaja en la siguiente llamada del bombeo
   de cada backup, sin más entradas si no hay. Cada backup aplica sus entradas contiguas hasta
   ese `commit_seq`. Por eso un backup siempre sirve un **prefijo** de lo confirmado
   (garantía G5).
7. **Fallos.**
   - Si no hay W copias en 2 s: 504 `deadline_exceeded`, con resultado **desconocido**; el
     cliente reintenta con el mismo `request_id`.
   - Si el primario está muerto o no está listo: 503 `unavailable`.
   - Si responde `not_primary`: el coordinador refresca el mapa y reintenta una vez.

En F1 todo es en memoria: "confirmada" significa "en la memoria de W réplicas", no "en disco".

## 6. Arranque

1. `ray-head` arranca GCS, dashboard y el proxy de Ray Client. Los tres workers se unen con
   8 CPU lógicas cada uno.
2. El gateway hace `ray.init("ray://ray-head:10001")` y crea u obtiene (`get_if_exists`) el
   `Catalog`, que es `detached` y está fijado al head.
3. `Catalog.bootstrap()` es idempotente, también con llamadas concurrentes (un lock):
   - crea un placement group `STRICT_SPREAD` por shard y una réplica con nombre (`dvs:sN/rI`)
     en cada bundle. Espera a cada grupo 60 s como mucho: si faltan nodos, falla con un error
     claro y libera lo reservado, en vez de dejar el gateway colgado;
   - lee el nodo real de cada réplica y elige como primario la de menos primarios en su nodo;
   - configura primero los backups y luego los primarios, con sus peers;
   - publica el `ShardMap` versión 1.
4. `/v1/health` responde 200 en cuanto el coordinador tiene mapa, y el Compose espera a eso.
   Si el gateway se reinicia, reutiliza el `Catalog` y las réplicas existentes.

## 7. Despliegue y evidencia de ejecución distribuida

- **Compose** (`deploy/ray/docker-compose.yml`):
  - `ray-head` (0 CPU);
  - `ray-worker-1..3` (8 CPU lógicas, `NET_ADMIN` para `tc netem`);
  - `gateway` (:8080).
- Todos comparten la imagen `dvs-ray:2.60.1-py312` y el volumen `./runs`.
- **Arranque:** `make up-ray` espera a que todo esté sano y comprueba con `ray status` y
  `check_cluster.py` que hay exactamente 4 nodos.
- **Réplicas en procesos y nodos distintos:** `/v1/admin/status` (en cada `status_before.json`
  de `experiments/results/f1/`) da para cada réplica su `node_id`, `pid` e `incarnation`.
  - Las 3 réplicas de cada shard están en 3 `node_id` distintos.
  - Cada réplica escribe su propio log `replica-sN-rI-<pid>.jsonl`.
  - Los primarios quedan repartidos entre los tres workers.
- **Configuración** (`deploy/ray/config.ray.yaml`): S, RF, W, plazos, límites, admisión,
  `max_restarts`, colecciones y claves (guardadas como sha256).
