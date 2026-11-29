# Mapa de dependencias del middleware

> ✅ **Completo:** tablas corregidas con lo **observado** en la sonda de semántica de Ray
> (`tests/integration/test_ray_semantics.py`), en el Compose y en el experimento inicial.
> **Qué pide la metodología:** para cada requisito distribuido, qué lo proporciona en la Fase 1
> y qué pregunta abre para el rediseño nativo. La última columna anticipa nuestra respuesta.

| Requisito distribuido | Mecanismo en Fase 1 (Ray) | Pregunta para el rediseño nativo | Respuesta prevista en Fase 2 |
|---|---|---|---|
| Ejecución remota | Llamadas a métodos de actor (`.remote()`) | ¿Qué protocolo explícito hace falta? | gRPC unario gateway → nodo; RPC de Raft entre réplicas |
| Worker con estado | Actor `ShardReplica` (estado en memoria) | ¿Qué proceso posee el estado y cómo se recupera? | Réplica en el proceso del nodo; log persistente + snapshot; puesta al día vía Raft |
| Scheduling / placement | Placement groups `STRICT_SPREAD` (uno por shard: sus RF réplicas en nodos distintos) y recursos lógicos; el `Catalog`, fijado al head | ¿Hace falta scheduling dinámico? | No: placement estático en la configuración (anti-afinidad de réplicas) |
| Resultado remoto | `ObjectRef` + `ray.get`/`ray.wait` | ¿Basta un job ID + result store? | No hay trabajos largos: respuesta síncrona de la RPC con deadline |
| Membresía / directorio | GCS + actores con nombre | ¿Bootstrap estático, registro, gossip, DHT, coordinador? | Lista estática de nodos + líder por shard vía Raft (pista `not_leader`) |
| Quién manda en cada shard | Primario fijo, elegido por el `Catalog` al arrancar (equilibrado por nodo); no cambia nunca | ¿Quién decide y cómo se evita el split-brain? | Elección de Raft por shard; término como fencing |
| Reintento | **Ray no reintenta nada aquí:** `max_restarts = 0` por defecto y no usamos `max_task_retries`. Los reintentos son nuestros: el SDK con backoff y el mismo `request_id` (429/503/504), un reintento tras `not_primary`, el hedge de lecturas y el reenvío de lotes a los backups | ¿Cuál es la semántica real de reintento? | La misma, explícita: escrituras idempotentes por `(colección, id, request_id)`; reintentos del cliente y del líder de Raft; hedge solo para lecturas |
| Fallo de un worker | `RayActorError`; reinicio **con estado vacío** | ¿Cómo se detecta y qué estado sobrevive? | Timeouts + elección; recuperación desde disco; estado "lista" |
| Esperas acotadas | `asyncio.wait_for` sobre el `ObjectRef` + `ray.cancel` explícito (un timeout local no detiene la llamada remota) | ¿Cómo se implementan plazos y cancelación? | Deadlines de gRPC + `asyncio.wait` + cancelación |
| Serialización | Pickle/Arrow, transparente | ¿Qué formato y cómo se versiona? | Protobuf; vectores `<f4` en bytes; campo de versión |
| Concurrencia en el estado | Actor **async** (`max_concurrency` 64): las llamadas se intercalan en los `await`; aplicar una entrada no tiene `await`, así que es atómico en el bucle de eventos del actor. Ray **no** ordena las llamadas (sonda de semántica): el orden lo pone nuestro `seq` | ¿Cómo se serializa el acceso? | Cola de comandos acotada de la réplica, un hilo |
| Recursos | Recursos lógicos de Ray (`num_cpus`) | ¿Qué restricciones importan realmente? | Límites del contenedor + colas y semáforos acotados |
| Observabilidad | Dashboard y logs de workers de Ray | ¿Qué evidencia debe exponer la versión nativa? | Logs JSON con term/index/IDs, métricas p50/p95/p99, historias + checker |

## Lo que Ray **no** nos da (y por eso es código nuestro desde la Fase 1)

- **Persistencia:** `max_restarts` reinicia el actor con el índice vacío.
- **Consenso y orden:** Ray no ordena ni siquiera las llamadas de un mismo llamador a un actor
  async (sonda de semántica); el orden por shard lo pone el `seq` del primario.
- **Retransmisión:** si un `replicate` se pierde o se rechaza, Ray no lo reenvía. El primario
  reenvía a cada backup desde el prefijo que tiene (puesta al día).
- **Idempotencia** de nuestras operaciones (`request_id` + dedup).
- **Política de degradación:** plazos, parciales y formato de respuesta.
- **Merge determinista** y semántica de visibilidad.

## Semántica de Ray observada (sonda de semántica)

Medido con Ray 2.60.1 en una sola máquina. Reproducible con `make test-integration`
(`tests/integration/test_ray_semantics.py`).

| Pregunta | Observado | Consecuencia en el diseño |
|---|---|---|
| ¿Respeta Ray el orden de las llamadas de un mismo llamador a un actor **async**? | **No.** En 2000 llamadas aparecen entre 71 y 83 inversiones de orden (tres ejecuciones), incluso en métodos sin `await` | Los backups guardan las entradas en un buffer por `seq` y solo aplican de forma contigua (`BackupLog`). Sin ese buffer, el orden total por shard se rompería. |
| ¿Qué estado queda tras reiniciar un actor (`max_restarts > 0`)? | El actor vuelve con `was_current_actor_reconstructed = True` y el **estado vacío**: 0,12 s tras `ray.kill`, 1,76 s tras `kill -9` del proceso | Ray da disponibilidad del *proceso*, no de los *datos*. La réplica reconstruida se marca **no lista** y no sirve lecturas. En F2 harán falta persistencia y puesta al día. |
| ¿Qué ve el llamador mientras el actor se reinicia? | `ActorUnavailableError` durante el hueco | El transporte lo trata como `ReplicaUnreachable` → failover a otra réplica |
| ¿Y sin reinicios (`max_restarts = 0`)? | `ActorDiedError` (subclase de `RayActorError`) al instante | Ídem: la réplica queda fuera y el coordinador usa las demás |
| ¿Un timeout local (`asyncio.wait_for`) detiene el trabajo remoto? | **No.** El actor sigue ejecutando la llamada | El transporte llama a `ray.cancel` cuando vence el timeout o se cancela la espera |
| ¿Funciona `ray.cancel` sobre una tarea async en curso? | Sí: el actor recibe `CancelledError` y el llamador `TaskCancelledError` | Los hedges perdedores y lo pendiente al vencer el plazo se cancelan de verdad |
| ¿Hay backpressure por handle (`max_pending_calls`)? | Sí: `PendingCallsLimitExceeded` al **enviar** la llamada, en el lado del llamador | Se mapea a `ReplicaOverloaded` → `overloaded` (429) en escrituras, otra réplica en lecturas |
| ¿Es idempotente crear un actor con nombre y `get_if_exists=True`? | Sí: devuelve el mismo actor con su estado | El `Catalog` puede reejecutar el arranque sin duplicar réplicas |
| ¿Funciona el gateway como **Ray Client** (`ray://head:10001`, opción del Compose)? | Sí: bootstrap, escrituras, búsquedas, `ray.cancel` y la CLI de fallos funcionan; contrato verde. Toda llamada del gateway pasa por el proxy de Ray Client del head | Dependencia extra: el head es el punto de entrada del gateway al clúster (si cae, el gateway pierde el clúster). En F2 desaparece: el gateway habla directo con los nodos |
| ¿Es fiable abrir muchas conexiones cortas de Ray Client (la CLI de fallos)? | **Depende de la versión de gRPC.** El proxy del head hace `fork()` de un servidor por cliente con hilos de gRPC activos. Con gRPC 1.85.4 (imagen `Dockerfile.offline`) ~1 de cada 4 hijos abortaba (`next_worker->state == KICKED`) y el cliente quedaba colgado 30 s; con `GRPC_POLL_STRATEGY=poll`, 0 fallos. Con gRPC 1.75.0 (imagen oficial `rayproject/ray`) y el poller por defecto: 16 de 16 bien | Fijado en el Compose para las dos imágenes. Una combinación de versiones de dependencias que el runtime no fija cambia la fiabilidad. En F2 no hay proxy ni `fork()` |
| ¿Son baratas las llamadas de "directorio" (`ray.get_actor`) desde el gateway? | **No.** Es síncrona y, con Ray Client, cruza el proxy hasta el GCS. Hecha en el bucle de eventos mientras un actor se reiniciaba, congeló el gateway >1 s y **todas** las búsquedas en curso vencieron su plazo (parciales con cobertura 0) | Se hace en un hilo con timeout; el handle se conserva durante los reinicios. En F2, ninguna llamada bloqueante en el bucle de eventos |
| ¿Dónde coloca Ray un actor sin CPU (el `Catalog`)? | En cualquier nodo, también en un worker. Al matar ese worker murió el `Catalog` y el gateway respondía 500 a todo (incluido `/health`) | Se fija al head y el gateway sirve con el último mapa conocido. En F2 el mapa es configuración estática y cada nodo lo conoce |
| ¿Ray 2.60 autentica las conexiones? | Sí, si existe `~/.ray/auth_token`: el head exige token y el cliente `ray://` solo lo envía con `RAY_AUTH_MODE=token`. En el Compose no hay token y queda desactivado | Coherente con el modelo de amenazas (red interna confiable), y se declara |

## Observaciones del experimento

Lo que hizo Ray en el despliegue de 4 nodos durante el experimento inicial
([`04_experimento_inicial.md`](04_experimento_inicial.md), evidencia en
`experiments/results/f1/`), y en qué difirió de lo que esperábamos.

| Situación | Esperado | Observado | Qué cambia para el rediseño |
|---|---|---|---|
| `kill -9` del primario, `max_restarts = 0` (E1a) | `ActorDiedError` y fuera | Así fue. Ray no hizo nada más: el shard se quedó sin primario hasta el final | La disponibilidad de escrituras tras un crash es responsabilidad nuestra: elección de líder (Raft) |
| Ídem con `max_restarts = 3` (E1b) | Vuelve vacío | Vuelve en **0,15 s** con PID nuevo, `applied_seq = 0` y **sin su rol** (el constructor no sabe que era primario). Nuestra marca "no lista" evitó servirlo | Recuperar = persistencia + puesta al día + volver a saber su papel, no solo reiniciar el proceso |
| Mientras el actor se reinicia | Error rápido y failover | Error rápido, pero nuestra llamada **síncrona** a `ray.get_actor` (directorio en el GCS, a través del proxy) congeló el gateway más de 1 s: búsquedas con cobertura 0 | Ninguna llamada de directorio en el camino crítico; en F2 el directorio es la configuración local |
| `docker kill` de un worker (prueba de fallos, E1c) | Los actores de ese nodo mueren | Así fue, y además **el `Catalog`**, que Ray había puesto en un worker aunque tenía 0 CPU. Sin él, el gateway daba 500 | Los actores de control también necesitan placement explícito. En F2 no hay coordinador central: cada nodo conoce el mapa |
| Dos workers caídos a la vez (E1c) | Cobertura completa (queda 1 réplica por shard) y escrituras sin quórum | Así fue: 3000 búsquedas bien; escrituras `503`/`504`. Los nodos volvieron a unirse (4 vivos), pero Ray **no recreó** las réplicas | RF = 5 con mayoría 3 para tolerar 2 fallos; y reincorporar réplicas con su estado (Raft + snapshot) |
| Una réplica lenta, 500 ms (E2a) o red lenta, 200 ms (E2c) | El hedge la esquiva | 0 parciales; p99 +35–45 ms; pocos hedges porque la sospecha local la aparta | Sin cambios: plazo, hedge y sospecha son nuestros y pasan a F2 |
| Shard entero lento (E2b) o caído (E2d) | Parciales marcados | Parciales con cobertura 0,75 y recall ≈ 0,75; los lentos tardan 301,5–344,9 ms (plazo 300 ms), los caídos no esperan | Ídem: la política de parciales es nuestra |
| Concurrencia sobre los mismos ids (E3) | "El buzón del actor serializa" | 0 mezclas, pero **no** por el buzón: el actor es async y Ray no ordena las llamadas (sonda de semántica). Lo garantizan el `seq` y el apply sin `await` | En F2, cola de comandos de un hilo por réplica + orden del log de Raft |
| Conexiones cortas de Ray Client (CLI de fallos) | Transparentes | Con la imagen offline (gRPC 1.85.4), ~1 de cada 4 colgada 30 s por el `fork()` del proxy con hilos gRPC, hasta fijar `GRPC_POLL_STRATEGY=poll`. Con la oficial (gRPC 1.75.0) no se reprodujo | Un proxy de middleware es una dependencia operativa más: F2 usa canales gRPC directos y sin `fork()` |

**Lo que difirió de lo esperado:**

- El mapa prerrellenado decía "buzón del actor: una llamada a la vez" y "`ray.wait`". Ninguno
  de los dos describía nuestro uso real: actor async, `wait_for` y `cancel`.
- No esperábamos los tres costes ocultos del middleware:
  - el directorio bloqueante;
  - el placement implícito del `Catalog`;
  - el proxy de Ray Client.

  Los tres aparecieron solo al desplegar en varios nodos e inyectar fallos. Ninguno salió en
  los tests de un solo nodo.
- Una revisión externa del código encontró dos más, del mismo tipo y que la campaña no cubría:
  - **`ray.cancel` también bloquea con Ray Client:** es una llamada síncrona al head. Se
    ejecutaba en el bucle de eventos por cada hedge perdedor y cada plazo vencido; ahora va en
    un hilo.
  - **Backpressure que se convierte en fallo:** con un backup lento, su handle llegaba a
    `max_pending_calls` y la excepción, sin capturar, cortaba el recuento de acks del backup
    sano. Escrituras que tenían quórum acababan en 504, y el backup lento perdía entradas para
    siempre.

    Se reprodujo con Ray real y se corrigió con un bombeo por backup: una llamada en vuelo,
    con timeout, y reenvío desde su prefijo. Lo cubre un test de integración con
    `max_pending_calls = 4`.
