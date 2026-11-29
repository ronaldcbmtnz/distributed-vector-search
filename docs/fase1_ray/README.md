# Fase 1 — Prototipo distribuido con Ray

> **Entrega:** 1 dic 2026, 23:59 UTC−4 · **Peso:** 15 %
> (prototipo 7 % · arquitectura + dependencias 5 % · experimento inicial 3 %).
> La tolerancia a fallos **no** se exige en esta parte.

## Propósito (según la metodología)

Ray Core funciona temporalmente como andamiaje de middleware para entender el problema antes de
invertir en infraestructura. La pregunta no es solo *"¿puede Ray resolver esto?"*, sino también
*"¿qué tuvo que hacer Ray para que este código, aparentemente simple, funcionara entre procesos
o máquinas?"*.

## Artefactos requeridos

| # | Artefacto | Documento / ubicación | Estado |
|---|---|---|---|
| 1 | Prototipo Ray funcional con ejecución distribuida real (varios workers/procesos) | código en `src/`; despliegue en `deploy/` | ✅ contrato verde contra el Compose de 4 nodos |
| 2 | Diagrama de arquitectura: componentes lógicos + runtime Ray del que dependen | [`02_arquitectura_ray.md`](02_arquitectura_ray.md) | ✅ |
| 3 | Contrato de comportamiento/API **sin** detalles de Ray | [`01_contrato_api.md`](01_contrato_api.md) | ✅ congelado (v1, 2026-11-28) |
| 4 | Mapa de dependencias del middleware | [`03_mapa_dependencias_middleware.md`](03_mapa_dependencias_middleware.md) | ✅ |
| 5 | Experimento inicial (fallo, concurrencia o workload controlado) | [`04_experimento_inicial.md`](04_experimento_inicial.md) | ✅ evidencia en `experiments/results/f1/` |

## Checklist de entrega

- [x] `make up-ray` levanta el clúster (head + workers) y la API.
- [x] `make check` en verde y `DVS_BASE_URL=http://127.0.0.1:8080 make test-contract` pasa contra el clúster.
- [x] Los logs y `/v1/admin/status` muestran réplicas en **procesos y nodos distintos**.
- [x] El experimento inicial tiene evidencia legible por máquina (logs/CSV), no solo capturas.
- [x] Están `ai_use.yaml` y el aviso de terceros en el README.
- [x] Tag `v1-ray`.
- [ ] Issue en GitHub con tema, nombres completos + grupos y enlace.

## Puerta de salida (respondida el 2026-11-28)

> Tras responderlas, el contrato observable **se congela**
> ([`01_contrato_api.md`](01_contrato_api.md), versión 1). Solo se cambia con justificación
> explícita en su historial y en el registro de decisiones.

### 1. ¿Qué problema resuelve la aplicación?

Guardar vectores (embeddings que trae el cliente) con metadatos y responder "¿cuáles son los
k más parecidos a este, entre los que cumplen este filtro?", repartiendo los datos en varios
nodos. Repartir los datos sirve por memoria, throughput y disponibilidad, pero crea los
problemas que el sistema debe resolver de forma explícita:

- consultar todas las partes y fusionar un top-k exacto;
- responder a tiempo aunque una parte esté lenta o caída, y decirlo;
- definir qué escrituras ve una búsqueda;
- reintentar sin duplicar;
- sobrevivir a fallos.

Detalle en [`../00_introduccion.md`](../00_introduccion.md) §1–2.

### 2. ¿Qué comportamiento externo debe sobrevivir al rediseño?

El contrato congelado:

- **La API REST:** upsert, insert y update condicionales, delete, get, lote y búsqueda con
  filtros, con sus errores y códigos.
- **Las garantías G1–G9 y la no garantía G10:**
  - el top-k exacto y determinista con cobertura completa;
  - los parciales siempre marcados (`partial`, `coverage`, `missing_shards`) dentro del plazo;
  - tres niveles de visibilidad con tokens `{shard, seq}`;
  - la idempotencia por `request_id`, sin expiración;
  - vector y metadatos siempre juntos;
  - el orden total por shard.

G1 (ninguna escritura confirmada se pierde, ni con dos fallos) solo se **promete** en F2. Los
tests de contrato son el instrumento: deben pasar sin cambios contra la versión nativa (en la Fase 2).

### 3. ¿Qué comportamiento viene de mi código?

Todo lo que el contrato promete:

- **Validación, autenticación, autorización, admisión y rate limit:** `api/`.
- **Ruta de cada operación:**
  - el reparto por hash (`core/hashing.py`);
  - la elección de réplica por nivel y la sospecha local (`coordinator/routing.py`);
  - el plazo global, el hedge, la cancelación y los parciales
    (`coordinator/scatter_gather.py`);
  - el merge determinista (`core/merge.py`).
- **Escrituras:**
  - el orden por shard (`seq` del primario);
  - la replicación a los backups con confirmación por W copias del prefijo y el buffer por
    `seq` contra el desorden (`core/replication.py`);
  - la deduplicación con huella y la tabla de peticiones en vuelo (`core/shard_core.py`,
    `shard_actor.py`).
- **Lecturas:** los niveles `eventual`, `read_your_writes` y `strong` con respuestas `stale` y
  `unserved`.
- **Seguridad ante reinicios:** la marca "no lista" de una réplica reconstruida.
- **El núcleo de búsqueda:** índice exacto, filtros y aplicación atómica (`core/`).

### 4. ¿Qué comportamiento viene de Ray?

La infraestructura que mueve ese código entre procesos y máquinas:

- **Ejecución remota:** llamadas a métodos de actor, serialización y `ObjectRef` esperables.
- **Directorio:** actores con nombre en el GCS y `get_if_exists` para un arranque idempotente.
- **Membresía de nodos y placement:** placement groups `STRICT_SPREAD` y recursos lógicos.
- **Un proceso por actor**, con su bucle de eventos.
- **Cancelación remota** (`ray.cancel`) y backpressure por handle (`max_pending_calls`).
- **Reinicio de actores** (`max_restarts`), que devuelve el proceso pero **no** los datos.
- **El acceso del gateway al clúster** por Ray Client.

Ray **no** aporta ninguna de las garantías del contrato. Tampoco ordena las llamadas a un actor
async.

Detalle, con la pregunta de rediseño para cada punto, en
[`03_mapa_dependencias_middleware.md`](03_mapa_dependencias_middleware.md).

### 5. ¿Qué semántica de fallo observé en vez de asumir?

Medido en [`04_experimento_inicial.md`](04_experimento_inicial.md) y en la sonda de semántica de Ray:

- **Orden de llamadas:** Ray **no** respeta el orden de llamada de un mismo cliente a un actor
  async (entre 71 y 83 inversiones en 2000 llamadas).
- **Reinicio de un actor:**
  - Un actor reiniciado vuelve en 0,15 s con PID nuevo, el estado **vacío** y **sin su rol**.
  - Durante el hueco, el llamador recibe `ActorUnavailableError`; sin reinicio, `ActorDiedError`
    al instante.
- **Cancelación:** un timeout local **no** detiene la llamada remota, y `ray.cancel` sí lo hace,
  pero con Ray Client es una llamada bloqueante al head.
- **Backpressure y pérdidas:** Ray no reenvía un mensaje rechazado o perdido. Un backup cuyo
  handle se saturaba perdía entradas para siempre, hasta que el primario pasó a reenviar desde
  su prefijo.
- **Escrituras confirmadas:** 0 perdidas en todos los crashes (cruce de tokens confirmados con
  las réplicas supervivientes).
- **Sin failover:** un shard cuyo primario cae deja de aceptar escrituras para siempre, aunque
  Ray vuelva a tener los nodos. Las réplicas muertas no se recrean.
- **Dos nodos caídos** con RF = 3 / W = 2: búsquedas completas (queda una réplica por shard),
  escrituras imposibles (`503`/`504`).
- **Lentitud:** una réplica lenta la tapa el hedge (p99 +35–45 ms). Un shard entero lento o
  caído da parciales con cobertura 0,75 y recall ≈ 0,75; los lentos, en 301,5–344,9 ms con un plazo
  de 300 ms.
- **Costes ocultos del middleware** que solo aparecieron en el despliegue de varios nodos:
  - `ray.get_actor` bloqueante congeló el gateway;
  - Ray colocó el `Catalog` en un worker y se convirtió en punto único de fallo;
  - el proxy de Ray Client colgaba ~1 de cada 4 conexiones cortas con la versión de gRPC de la
    imagen offline (bug de `fork()` con gRPC; con la imagen oficial no se reprodujo);
  - `ray.cancel` bloqueaba el bucle del gateway (detectado en una revisión externa; con él
    fuera del bucle, el peor exceso sobre el plazo bajó de 106 a 45 ms).

Estas observaciones fijan el rediseño de la Fase 2:

- persistencia y puesta al día antes de declararse lista, y retransmisión con `nextIndex`;
- elección de líder con términos;
- RF = 5 con mayoría 3;
- membresía y mapa estáticos en cada nodo;
- ninguna llamada bloqueante en el bucle de eventos.
