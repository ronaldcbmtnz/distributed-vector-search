# Informe de arquitectura: motor distribuido de búsqueda vectorial sin Ray

- **Tema:** P19, motor distribuido de búsqueda vectorial.
- **Equipo:**
  - Ronald Cabrera Martínez, grupo C411.
  - Josué Javier Senarega, grupo C411.
- **Repositorio:** https://github.com/ronaldcbmtnz/distributed-vector-search
- **Entrega:** 2, informe de arquitectura de la Fase 2 (sistema nativo, sin Ray).

> Documento generado con `python -m tools.build_report` a partir de las secciones de
> `docs/informe_arquitectura/`, que son la fuente: los enlaces relativos llevan al código, a los
> tests y a la evidencia de los experimentos (`experiments/results/`) del repositorio.

## Índice

- [1. Servicio y garantías](#1-servicio-y-garantías)
- [2. Arquitectura sin Ray](#2-arquitectura-sin-ray)
- [3. Fichas por componente](#3-fichas-por-componente)
- [4. Operación de extremo a extremo](#4-operación-de-extremo-a-extremo)
- [5. Dos fallos y recuperación](#5-dos-fallos-y-recuperación)
- [Registro de decisiones](#registro-de-decisiones)
- [Referencias y avisos de terceros](#referencias-y-avisos-de-terceros)
- [Códigos internos](#códigos-internos)

---

# 1. Servicio y garantías

Esta sección define **qué promete el sistema a quien lo usa**. Las secciones 2 a 5 explican cómo
lo cumple. Las garantías llevan la numeración del contrato observable (G1–G10,
[`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md) §5), que se congeló al
cerrar la Fase 1: la Fase 2 cumple el mismo contrato, sin cambios, y además lo cumple ante dos
fallos simultáneos.

## 1.1 Clientes

**Aplicaciones** que guardan vectores (embeddings) con metadatos y piden los k más parecidos a
uno dado, con filtros sobre los metadatos. Acceden por HTTP/JSON a cualquiera de los **5
gateways**, uno por nodo (§2):
- con el **SDK de referencia** (`dvs.client`, síncrono y asíncrono) o su CLI `dvs`. El SDK genera
  el `request_id` de cada escritura, reintenta con el mismo `request_id`, cambia de gateway
  cuando uno no contesta (§3.1) y guarda los tokens que necesita `read_your_writes`;
- o con HTTP directo, siguiendo el contrato.

Cada cliente se identifica con una **API key**, que tiene permisos de lectura y/o escritura **por
colección**. Pueden ser muchos y concurrentes: cada gateway aplica un límite de peticiones por
clave y una admisión acotada, y lo que excede se rechaza con 429 en lugar de encolarse sin
límite (§3.2). La capacidad que se ofrece se fija con las mediciones de la calibración (§1.6).

**El operador**, que despliega los 5 nodos (`make up-native`), observa (`/v1/metrics`,
`/v1/admin/status` con una clave de administración y los logs JSON de cada proceso) e inyecta
fallos para los experimentos (`experiments/faults_native.py`).

## 1.2 Operaciones

| Operación | Petición | Efecto observable | Permiso |
|---|---|---|---|
| `upsert` | `PUT /v1/collections/{c}/vectors/{id}` | Crea o reemplaza vector y metadatos. Devuelve el **token** `{shard, seq}`: la posición de la escritura en la historia de su shard. | escritura |
| `insert` | `POST …/vectors` | Como `upsert`, pero falla con `already_exists` (409) si el id existe. | escritura |
| `update` | `PATCH …/vectors/{id}` | Cambia el vector y/o los metadatos. Falla con `not_found` (404) si no existe. | escritura |
| `delete` | `DELETE …/vectors/{id}` | El id deja de aparecer. Devuelve token e indica si existía. | escritura |
| lote | `POST …/vectors:batch` | Hasta 1000 upserts. Un resultado y un token **por elemento**, sin atomicidad entre ellos. | escritura |
| `get` | `GET …/vectors/{id}` | El vector vigente con su `seq`, o `not_found`. Admite los tres niveles de consistencia. | lectura |
| `search` | `POST …/search` | Top-k por distancia (L2 o `1 − cos`), con filtro opcional, nivel de consistencia y plazo. Declara `partial`, `coverage`, `missing_shards` y el detalle por shard. | lectura |

Toda escritura lleva un `request_id` (obligatorio): la escritura lógica es el par (`id`,
`request_id`). Los errores que se pueden reintentar son 429, 503 y 504. Un **504
(`deadline_exceeded`) significa resultado desconocido**: la escritura pudo aplicarse o no, y se
resuelve reintentándola con el mismo `request_id` (G2). **Un 503 en una escritura también puede
serlo**: si el proceso del líder muere con la escritura ya recibida, el gateway ve la conexión
cortada y responde 503, aunque la escritura quedara confirmada en la mayoría (contrato v1.2).
El remedio es el mismo, y el SDK ya lo hace solo. El contrato completo, con límites y
códigos de error, está en [`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md).

## 1.3 Resultados observables prometidos

Cada garantía se cuenta como una **historia**: lo que un cliente hace y lo que puede observar.
Después va lo que **nunca** observará y dónde se comprueba. "Confirmada" significa que el
cliente recibió 2xx; "dos fallos" significa dos componentes cualesquiera a la vez: dos procesos,
dos nodos, o un proceso y otro nodo (§1.5).

### G1. Una escritura confirmada no se pierde

**Historia.** A hace `upsert` de `v7` y recibe 200 con el token `{shard: 3, seq: 1042}`. Después
caen dos componentes, por ejemplo el nodo que lideraba el shard 3 y otro nodo. Cuando el shard
vuelve a responder, un `get` de `v7` con `strong`, hecho por A o por cualquier otro cliente,
devuelve esa versión o una posterior (otra escritura sobre `v7` que la reemplazó o la borró).

**Nunca observará** que `v7` vuelva a una versión anterior a 1042, ni que desaparezca sin un
`delete` posterior.

**Por qué.** El 200 solo se envía cuando la escritura está guardada con `fsync` en una mayoría (3
de las 5 réplicas del shard). Dos fallos dejan al menos una de esas 3, y cualquier líder futuro
la tiene (§3.4, §3.6).

**Evidencia.**
- `tests/integration/native/test_five_processes.py::test_kill_9_of_a_leader_elects_another_and_loses_no_confirmed_write`:
  5 procesos reales, `kill -9` del líder en mitad de escrituras, ninguna confirmada perdida.
- `tests/unit/native/persistence/test_file_store.py`: un `kill -9` en mitad de una escritura no
  pierde lo que ya devolvió, y un registro dañado impide arrancar en lugar de olvidar entradas.
- `tests/unit/native/test_gateway_failover.py::test_two_of_five_gateways_die_and_every_write_is_applied_once`:
  dos gateways mueren con SIGKILL a mitad de 60 escrituras; todas quedan aplicadas.
- `experiments/history_checker.py` (`lost_write`): en cada experimento, una lectura `strong`
  final de cada id escrito, comparada con lo confirmado (§1.6).

### G2. Reintentar una escritura es seguro

**Historia.** A envía `upsert(v7, request_id=r1)` y la conexión se corta antes de la respuesta,
o recibe 504 (o un 503 tras caer el líder). No sabe si se aplicó. Reintenta con el **mismo** `request_id`, en el mismo gateway o
en otro (el SDK lo hace solo). Si la primera llegó a aplicarse, recibe exactamente el mismo
resultado y el mismo token; si no, se aplica ahora. En ningún caso se aplica dos veces.

**Nunca observará** dos aplicaciones de `r1` (dos posiciones distintas en la historia del
shard), ni que un reintento tardío pise una escritura posterior de `v7`. Reusar `r1` sobre `v7`
con otro contenido devuelve `idempotency_conflict` (409).

**Por qué.** La tabla de deduplicación (`id`, `request_id`) → resultado forma parte del estado
replicado del shard: se aplica desde el log, así que sobrevive a reinicios y a cambios de líder
(D07, §3.5).

**Evidencia.**
- `tests/unit/native/test_gateway_failover.py::test_a_write_whose_answer_is_lost_is_applied_once`:
  el gateway aplica la escritura y la respuesta se pierde; el reintento en otro gateway recibe el
  mismo token y el shard la aplica una sola vez.
- `tests/unit/core/test_shard_core.py::test_duplicate_in_log_is_a_deterministic_noop`.
- `experiments/history_checker.py` (`duplicate_applied`).

### G3. Vector y metadatos de una escritura se ven siempre juntos

**Historia.** Dos clientes escriben `v7` muchas veces y a la vez, con el número de versión en el
primer componente del vector y en `metadata.ver`. Cualquier lectura devuelve un vector y unos
metadatos de la **misma** escritura.

**Nunca observará** el vector de una versión con los metadatos de otra.

**Por qué.** Cada escritura es una sola entrada del log, y la máquina de estados del shard la
aplica entera, en un único hilo, antes de atender la siguiente lectura (§3.5).

**Evidencia.**
- Experimento E3 de la Fase 1: 2000 lecturas concurrentes con escrituras, **0 mezclas**
  (`experiments/results/f1/f1-e3/report.md`, comprobado con `experiments/e3_checker.py`).
- `tests/unit/native/node/test_replica_runtime.py::test_concurrent_reads_never_see_vector_and_metadata_of_different_versions`:
  lecturas concurrentes con escrituras sobre la réplica de la Fase 2, nunca una mezcla.
- E3 contra la Fase 2 en el Compose, con el mismo checker: 2000 lecturas, **0 mezclas**
  (`experiments/results/f2/f2-e3/`).

### G4. Cada shard tiene una sola historia, y para un id gana la última escritura

**Historia.** A y B escriben `v7` casi a la vez y reciben tokens del mismo shard, `seq` 1050 y
1051. Toda lectura posterior que refleje las dos devuelve la de 1051. Un `insert` y un `delete`
concurrentes sobre el mismo id se deciden en ese mismo orden, igual en las 5 réplicas.

**Nunca observará** dos escrituras distintas confirmadas en la misma posición de un shard, ni
dos réplicas que apliquen la misma posición de forma diferente.

**Por qué.** El orden lo fija el log de Raft de cada shard: un líder por término, y una entrada
comprometida nunca cambia (§3.4).

**Evidencia.**
- `tests/unit/native/raft/test_fuzz.py`: simulación aleatoria con el comprobador de invariantes
  (`tests/unit/native/raft/invariants.py`: un líder por término, logs coincidentes, completitud
  del líder y aplicación idéntica) en cada paso; 500 semillas con `make test-raft-long`.
- `experiments/history_checker.py` (`token_collision`: dos escrituras con el mismo token).

### G5–G7. Cada lectura ve tanto como pidió

El cliente elige en cada lectura (`get` o `search`) qué frescura necesita.

**`eventual` (G5).** B busca con `eventual` justo después de que A confirme `v7`. Puede ver `v7`
o no verlo todavía, pero lo que ve es un estado que existió en cada shard: un prefijo de su
historia confirmada. **Nunca** ve una versión que nadie escribió ni una escritura que no llegó a
confirmarse y luego se descartó.

**`read_your_writes` (G6).** A confirma `v7` (token `{3, 1042}`) y luego busca con
`read_your_writes` pasando sus tokens (el SDK los guarda solo). El shard 3 responde desde un
estado que **incluye** la posición 1042, o aparece en `missing_shards` con motivo `stale`.
**Nunca** responde, sin decirlo, desde un estado anterior a la escritura de A.

**`strong` (G7).** B busca con `strong`. Para cada shard, el resultado incluye **todo** lo que
cualquier cliente tenía confirmado antes de que la búsqueda empezara. Si el shard no puede
garantizarlo (por ejemplo, su líder quedó aislado en una partición), aparece como faltante o la
búsqueda devuelve 503, pero **nunca** devuelve datos atrasados.

**Por qué.** `read_your_writes` exige que la réplica haya aplicado hasta el token, y si no, la
petición se redirige al líder sin esperar (§3.2, §3.5). `strong` pasa por el líder, que antes de
leer confirma con una mayoría que sigue siéndolo (*read index*, §3.4).

**Evidencia.**
- `tests/unit/native/node/test_replica_reads.py`: los tres niveles en una réplica, incluido
  `test_read_your_writes_on_a_lagging_replica_is_stale_at_once` y
  `test_strong_read_on_an_isolated_leader_never_returns_data`.
- `tests/unit/native/raft/test_read_index.py::test_stale_leader_never_serves_a_strong_read`.
- `tests/unit/coordinator/test_scatter_gather.py::test_read_your_writes_redirects_stale_backup_to_primary`.
- `experiments/history_checker.py` (`stale_strong_read`, `read_your_writes`, `resurrection`,
  `phantom`): cada lectura por id de un experimento se empareja con la escritura que vio.
- **Con el fallo activo**, en el Compose (RJ-14, `experiments/results/f2/rj14-reads/`): lecturas en los
  tres niveles mientras faltan el nodo líder, dos nodos o la conexión 2|3; 2 653 respondidas, 0
  violaciones. Por la minoría de la partición, `eventual` sigue respondiendo con una versión atrasada, y
  `strong` y `read_your_writes` dan 503 en vez de esa versión (detalle en §5.4).

### G8. Una búsqueda responde dentro de su plazo, y si le falta un shard lo dice

**Historia.** B busca con `deadline_ms = 300` mientras un shard no responde. Recibe la respuesta
en menos de 300 + 100 ms, medidos en el cliente, con `partial: true`, `coverage < 1` y el shard
en `missing_shards` con su motivo (`unreachable`, `unserved` o `stale`). Si pide
`allow_partial: false`, recibe 503.

**Nunca observará** un resultado incompleto sin marcar, ni una espera sin límite. Si no responde
ningún shard, recibe `results: []` con `partial: true` y `coverage: 0`, no una lista vacía sin
marcar.

**Por qué.** Cada consulta a un shard tiene plazo, y el gateway responde con lo que tiene cuando
este vence (§3.2).

**Evidencia.**
- `tests/contract/test_http_contract.py::test_partial_search_is_explicit_when_faults_are_prepared`
  y `::test_search_without_partial_results_returns_unavailable_when_faults_are_prepared`, sin
  cambios desde la Fase 1.
- `deadline_check` del harness: 0 búsquedas por encima de 300 + 100 ms en la campaña de la Fase 1
  (`experiments/results/f1/`) y, en la Fase 2, en todas las ejecuciones de pares, recuperación y
  partición (RJ-05…RJ-07), con un nodo lento para el resto del clúster (`netem` con
  `scope=cluster`, `rj12-netem-cluster/`) y con un 5 % de pérdida en lo que sale de un nodo
  (`f2-f4-loss5/`).
- **Condición** (§1.6): el tramo cliente → gateway sano y el anfitrión sin saturar. Fuera de ella
  hay búsquedas que llegan tarde, y se declaran: con `netem` sobre todo el tráfico de un nodo,
  23 por su propio gateway, cuya respuesta sale con +200 ms (`f2-rj12-netem-all`); con un
  proceso congelado y el anfitrión saturado (Docker Desktop), hasta 906 (`f2-rj12-proc-pause`);
  con dos nodos congelados, 4, de clientes que esperaban a un gateway congelado
  (`f2-pause-pair`); y cuando el firmware de la máquina la congeló unos segundos, búsquedas con
  cobertura 0 por todos los gateways a la vez (ejecuciones repetidas, §5.2).

### G9. Con cobertura completa, el top-k es exacto y determinista

**Historia.** B busca con `coverage = 1`. Recibe exactamente los k vectores más cercanos del
estado que observó, ordenados por (`distance`, `id`). Si repite la búsqueda sobre el mismo
estado, en otra réplica o después de un reinicio, obtiene los mismos ids y las mismas distancias,
bit a bit.

**Por qué.** Cada shard hace una búsqueda exacta, sin aproximación, y calcula las distancias en
el mismo orden sea cual sea la posición del vector en memoria. El gateway fusiona los top-k
locales con el mismo desempate (§3.2, §3.5).

**Evidencia.**
- `tests/unit/core/test_vector_store.py::test_bit_identical_distances_regardless_of_insertion_order`
  y `::test_ties_broken_by_id_including_at_cutoff`.
- `tests/unit/core/test_merge.py::test_tie_broken_by_id`.

### Disponibilidad ante dos fallos

**Historia.** Durante una carga continua caen dos componentes cualesquiera. Las búsquedas `eventual`
(el nivel por defecto) siguen con `coverage = 1`, porque cada shard conserva al menos 3 réplicas; en
una `strong`, un shard sin líder falta, marcado, hasta que hay líder nuevo. Si uno de los caídos lideraba
un shard, las escrituras de **ese** shard devuelven 503 durante una ventana acotada (`T_FAILOVER`
≤ 10 s) y después se aceptan; las de los otros shards no se interrumpen. Si cae un gateway, el
SDK reintenta en otro. Cuando el componente vuelve, se pone al día solo.

**Partición.** Si la red separa los nodos en un grupo de 3 y otro de 2, el lado de 3 sigue
escribiendo y leyendo con todos los niveles. El lado de 2 no confirma ninguna escritura y solo
sirve lecturas `eventual`. Al reunirse, lo que el lado de 2 no confirmó se descarta y todo
converge a la historia del lado de 3.

**Evidencia:** §5 (argumento por clases de pares y trazas), `make test-native` (§1.6) y el
failover entre gateways de `tests/unit/native/test_gateway_failover.py`.

## 1.4 Lo que el sistema no garantiza

- **Snapshot global entre shards (G10).** Una búsqueda consulta cada shard por separado y en
  momentos ligeramente distintos. Si A confirma `v7` (shard 3) y después `v9` (shard 5), una
  búsqueda `eventual` puede ver `v9` y no `v7`. Con `strong`, cada shard por separado incluye todo
  lo confirmado antes de empezar, pero no se garantiza un corte coherente entre shards.
- **Transacciones entre ids.** Un lote no es atómico: cada elemento tiene su propio resultado y
  su propio token, y puede confirmarse uno y fallar otro.
- **Lecturas monótonas con `eventual`.** Dos lecturas `eventual` seguidas del mismo cliente
  pueden atender réplicas distintas, y la segunda puede ver un estado más antiguo. Quien lo
  necesite usa `read_your_writes` o `strong`.
- **Más de dos fallos simultáneos.** Si un shard pierde 3 de sus 5 réplicas, deja de aceptar
  escrituras y lecturas `strong` hasta que vuelva una (devuelve 503). Lo ya confirmado no se
  pierde mientras los discos de las réplicas sigan intactos, pero la disponibilidad no se promete.
- **Pérdida de disco.** Una réplica con el log corrupto no arranca y cuenta como un fallo. Si se
  pierden los discos de una mayoría de réplicas de un shard, lo confirmado en ese shard puede
  perderse.
- **Componentes bizantinos** (que mienten o se comportan de forma arbitraria) y atacantes dentro
  de la máquina o de la red interna (§1.5).
- **Exactamente una vez sin la ayuda del cliente.** Si un cliente reintenta con un `request_id`
  nuevo, para el sistema es otra escritura. El SDK nunca lo hace.
- **Conocer el resultado de una escritura sin reintentar.** Tras un 504 o un corte, el resultado
  queda desconocido hasta que el cliente reintenta (G2).
- **Latencia bajo sobrecarga.** Por encima de la capacidad, el sistema rechaza (429) o marca
  resultados parciales dentro del plazo, en lugar de encolar sin límite.
- **Cambiar el número de nodos o de shards en caliente.** La configuración es estática (D11): no
  hay rebalanceo ni altas y bajas de nodos.

## 1.5 Modelo de fallos y de confianza

**Fallos que el diseño tolera:**
- **Parada y recuperación** (crash-recovery) de cualquier proceso o nodo, con **disco estable**:
  lo que se guardó con `fsync` sigue ahí al volver. Un nodo que cae pierde sus dos procesos.
- **Red no fiable:** mensajes perdidos, retrasados o reordenados, y particiones. Los canales son
  TCP (HTTP y gRPC) con plazos en cada llamada; un componente que no responde solo se puede
  **sospechar** por timeout, nunca distinguir con certeza de uno lento. Medido con un 5 % de
  pérdida en todo lo que sale de un nodo hacia el resto del clúster: ninguna elección, ningún
  parcial, 0 violaciones, y el p99 de las operaciones pasa de 72 a 102 ms mientras dura
  (`experiments/results/f2/f2-f4-loss5/`, registro en `experiments/results/f2/review-final/`).
- **Tiempos asíncronos.** La corrección no depende de ningún plazo: los timeouts solo deciden
  cuándo reintentar, sospechar o convocar una elección. El sistema avanza cuando la red y los
  procesos se comportan "a tiempo" el tiempo suficiente.
- **Relojes no sincronizados.** El orden lo dan los términos y los `seq` de cada shard, nunca la
  hora. Cada proceso usa su reloj monotónico solo para plazos; el de pared solo hace legibles los
  logs.

**Hasta dónde:** cualquier par de componentes a la vez (dos procesos, dos nodos, o un proceso y
otro nodo). Con 5 réplicas por shard, la mayoría es 3 y quedan como mínimo 3 vivas (§5.1).

**Supuestos declarados:**
- Los 5 nodos son contenedores en **una misma máquina**: simulan dominios de fallo, pero
  comparten núcleo, CPU y disco físico. La caída de la máquina entera queda fuera del modelo, y
  la CPU compartida afecta a los tiempos medidos. La máquina de las medidas (un portátil) llegó
  a congelarse unos segundos por su firmware: esas ejecuciones se reconocen (parciales con
  cobertura 0 por todos los gateways a la vez) y se repiten (§5.2).
- Los componentes no son bizantinos: pueden parar o callar, no mentir.

**Modelo de confianza:**

| Aspecto | Decisión |
|---|---|
| Activos | Los vectores y sus metadatos. |
| Principales | Clientes con API key, con permisos de lectura y/o escritura por colección; claves de administración, que leen `/v1/admin/status` (y solo eso, salvo que se les den también permisos de colección). |
| Frontera de confianza | Entre el cliente y el gateway. La red interna entre nodos se supone confiable. |
| Controles | Autenticación por API key (en la configuración solo se guarda su `sha256`); permisos por colección comprobados en el servidor, nunca con un filtro enviado por el cliente; límites de entrada (dimensión, `k`, metadatos, lote, complejidad del filtro); límite de peticiones por clave; el `request_id` hace que repetir una escritura autenticada no tenga un segundo efecto; los logs nunca llevan credenciales ni vectores completos (D16). |
| Fuera de alcance | Atacantes dentro de la máquina o de la red interna; componentes bizantinos. |

**Debilidades conocidas, aceptadas para este despliegue:**
- La API usa **HTTP sin TLS**: las API keys viajan en claro. Es aceptable solo porque los
  gateways se publican en `127.0.0.1`. Fuera de una máquina de laboratorio haría falta TLS.
- El canal gRPC interno **no se autentica**: quien alcance la red interna puede hablar con los
  nodos. Es la consecuencia del supuesto de red interna confiable.
- Los ganchos de fallos del servicio `Admin` (retrasos inyectados) están **activados** en la
  configuración desplegada (`fault_injection.enabled`), porque los usa la campaña de
  experimentos. Fuera de ella deben desactivarse.

## 1.6 Safety frente a liveness

**Safety** son las afirmaciones que se cumplen **siempre**, falle lo que falle: si se rompen, es
un error. **Liveness** son las que se cumplen **si hay suficientes componentes vivos y
conectados**. El **rendimiento** son objetivos medidos.

| Afirmación | Tipo | Condición | Evidencia |
|---|---|---|---|
| Una escritura confirmada no se pierde (G1) | Safety | Discos intactos de al menos una réplica de cada mayoría (siempre con ≤ 2 fallos) | `make test-native` (`kill -9` del líder); `test_file_store.py`; `history_checker` (`lost_write`) |
| Un solo líder por término; la minoría de una partición no confirma nada | Safety | Siempre | `test_fuzz.py` con `invariants.py`; `test_five_processes.py::test_partition_2_3_minority_commits_nothing_and_the_heal_converges` |
| Reintentar con el mismo `request_id` no aplica dos veces (G2) | Safety | Siempre | `test_gateway_failover.py`; `test_shard_core.py`; `history_checker` (`duplicate_applied`) |
| Vector y metadatos de la misma escritura (G3) | Safety | Siempre | E3 de la Fase 1 y contra la Fase 2 (0 mezclas en las dos; `f2-e3`); `e3_checker.py`; `test_replica_runtime.py` |
| Una sola historia por shard (G4) | Safety | Siempre | `invariants.py`; `history_checker` (`token_collision`) |
| Cada lectura ve tanto como pidió, o lo declara (G5–G7) | Safety | Siempre | `test_replica_reads.py`; `test_read_index.py`; `history_checker`, también con el fallo activo (RJ-14, `rj14-reads/`) |
| Un resultado incompleto siempre va marcado (G8) | Safety | Siempre | Suite de contrato, `-m faults` |
| Top-k exacto y determinista (G9) | Safety | Con `coverage = 1` | `test_vector_store.py`; `test_merge.py` |
| La búsqueda responde dentro de `deadline_ms` + 100 ms (G8) | Liveness acotada | Cliente en la misma máquina; tramo cliente → gateway sano; anfitrión sin saturar | `deadline_check`: 0 violaciones en la Fase 1 y en las ejecuciones de RJ-05…RJ-07, `rj12-netem-cluster` y `f2-f4-loss5`; las excepciones fuera de la condición, en G8 |
| Las búsquedas `eventual` tienen cobertura completa | Liveness | ≤ 2 fallos | §5.1; `make test-native` |
| Las escrituras se aceptan tras una ventana acotada | Liveness | ≤ 2 fallos; ventana `T_FAILOVER` ≤ 10 s solo en los shards cuyo líder cayó | §3.4; `make test-native` (`test_kill_9_of_a_leader_elects_another_and_loses_no_confirmed_write` mide el failover) |
| Un cliente sigue teniendo punto de entrada | Liveness | ≤ 2 gateways caídos | `test_gateway_failover.py`; `test_client_failover.py` |
| Un componente que vuelve se pone al día solo | Liveness | Su disco intacto | `test_five_processes.py::test_a_restarted_node_recovers_from_disk_catches_up_and_gets_ready`; §3.5 |
| El lado de 3 de una partición sigue escribiendo; el de 2 solo sirve `eventual` | Liveness | Partición 3 \| 2 | `test_five_processes.py::test_partition_2_3_minority_commits_nothing_and_the_heal_converges`; campaña (§5) |
| Escritura: p99 49 ms con 8 clientes (984 escrituras/s) en local; en el Compose, p99 93 ms con 178 escrituras/s y 121 búsquedas/s a la vez durante 10 min | Rendimiento | 100 000 vectores de dimensión 128 (local) o 5 000 (Compose), `fsync` | `make perf-native` (R-16, `experiments/results/f2/r16-perf/`); `experiments/rj04_calibration.sh` (RJ-04, `experiments/results/f2/rj04-calibration/`) |
| Búsqueda: **hasta 25 búsquedas/s con p99 ≤ 200 ms y sin parciales** (medido: 27,4/s con p99 167 ms y 0 % parciales; 22/s con 99 escrituras/s a la vez durante 10 min, p99 182 ms y 3 parciales de 13 261). Por encima, parciales marcados dentro del plazo, sin elecciones ni escrituras perdidas (8 clientes: 27,5 respuestas/s, 74 % parciales, 0 fuera de plazo) | Rendimiento | Compose de 5 nodos, 100 000 vectores, k = 10; el límite es el índice exacto en Python (D12) | `experiments/rj04_calibration.sh` (RJ-04); R-16 en local |
| `T_FAILOVER` de un shard cuyo líder cae, visto por el cliente: 1,1–1,6 s si cae el proceso del líder; 1,1–1,8 s con dos fallos a la vez, también con dos nodos enteros, y 2,7 s en un shard con voto dividido; 1,9–2,1 s en una partición 2\|3; 2,6–7,8 s con dos nodos congelados (`docker pause`), por los plazos con que el cliente descarta lo congelado (techo declarado: 10 s) | Rendimiento | Tiempos de §2.1 (RJ-04) | R-15 (local), RJ-01 (`experiments/results/f2/f2-rj01-kill9/`), RJ-05/RJ-07 (`experiments/results/f2/rj05-07-summary/`) y la pausa (`experiments/results/f2/review-final/`) |
| Un nodo reiniciado con 132 000 entradas está listo en 2,5 s; en el Compose, con 100 000 vectores, en 2,4 s, y tras 10 s caído con 5 000, en 1,6–2,1 s | Rendimiento | Ídem que la escritura | `make perf-native` (R-16); RJ-06 (`rj05-07-summary/`); clase E (`review-final/`) |
| Con un 5 % de pérdida en lo que sale de un nodo: 0 elecciones, 0 parciales, p99 de 72 a 102 ms | Rendimiento | `netem` con `scope=cluster`, 10 s | `experiments/results/f2/f2-f4-loss5/` |
| 0 elecciones con carga sostenida sin fallos (la campaña: 121 búsquedas/s y 178 escrituras/s; o la capacidad de búsqueda con 100 000 vectores), 10 min cada una | Rendimiento | Compose, tiempos de §2.1 | `experiments/rj04_calibration.sh` (RJ-04) |

## 1.7 Las preguntas del enunciado, y dónde se responden

| Pregunta | Respuesta corta | Detalle |
|---|---|---|
| ¿Qué estado existe y qué nodos lo poseen o replican? | Por shard: el log de Raft, y lo que se deriva de él (vectores, metadatos y tabla de deduplicación). Cada nodo tiene una copia de los 8 shards; la autoridad es el grupo de 5, nunca un nodo | §3.4–§3.6 |
| ¿Cuándo se reconoce una operación como completada y durable? | Al responder 2xx: la escritura está en el disco, con `fsync`, de 3 de las 5 réplicas | G1 (§1.3), §3.6 |
| ¿Qué operaciones son seguras de reintentar y cómo se suprimen los duplicados? | Las lecturas, siempre; las escrituras, con el mismo `request_id`: la tabla de deduplicación forma parte del estado replicado | G2 (§1.3), §3.5 |
| ¿Cómo se descubren los miembros y los puntos de entrada? | Lista estática e idéntica en todos; el líder de cada shard se aprende con `Status` y con las pistas `not_leader` | §3.7, §3.2 |
| ¿Qué ocurre durante el fallo de un único nodo? | Cada shard conserva 4 réplicas y quedan 4 gateways, así que el sistema aún tolera otro fallo. Las búsquedas `eventual` siguen completas. Si el nodo no lideraba ningún shard, tampoco espera ninguna escritura; si lideraba alguno, solo las de esos shards dan 503 hasta que hay líder nuevo (entre 1 y 2 s). El SDK cambia de gateway solo. Al volver, el nodo lee su log, se pone al día y no sirve lecturas hasta estar listo | §5.1; medido en `experiments/results/f2/rj14-reads/` (`leader`) y en RJ-06 |
| ¿Qué ocurre durante una partición, y qué cambia al repararla? | Solo escribe el lado con mayoría; el otro sirve `eventual`, atrasado. Al reparar, lo que ese lado no confirmó se trunca y todo converge | §1.3, §5.2 (clase P) |
| ¿Qué es seguridad y qué es disponibilidad o rendimiento? | Una tabla con el tipo, la condición y la evidencia de cada afirmación | §1.6 |
| ¿Qué evidencia usará la Fase 3 para demostrar, limitar o falsar estas afirmaciones? | Una campaña con un catálogo de escenarios (los comunes del curso y los propios: dos fallos por clase, shard no disponible, recall frente a cobertura). Cada uno lleva su predicción, con el resultado que la refutaría, versionada antes de ejecutarlo; un solo contraejemplo del checker refuta una garantía de seguridad | [`../PLAN_FASE3.md`](../PLAN_FASE3.md); [`../fase3_verificacion/05_predicciones_linea_r.md`](../fase3_verificacion/05_predicciones_linea_r.md) |


---

# 2. Arquitectura sin Ray

En la Fase 1, Ray ejecutaba las réplicas como actores, las colocaba en nodos distintos, servía de
directorio y las reiniciaba. En la Fase 2 no hay ningún middleware distribuido: cada una de esas
responsabilidades es un mecanismo nuestro, explícito y probado. Esta sección muestra qué
procesos hay, cómo se comunican (§2.1), qué reemplaza a cada cosa que hacía Ray (§2.2), qué no
se reconstruye (§2.3) y cómo se despliega (§2.4). El detalle de cada componente está en las
fichas de §3.

## 2.1 Nodos, procesos y canales

```
                 Clientes: SDK / CLI con la lista de los 5 gateways, o HTTP directo
                                  │ HTTP/JSON + API key
       ┌───────────────┬──────────┼──────────┬───────────────┐
       ▼               ▼          ▼          ▼               ▼
┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│ nodo n1     │ │ nodo n2     │ │ nodo n3     │ │ nodo n4     │ │ nodo n5     │
│ supervisor  │ │ supervisor  │ │ supervisor  │ │ supervisor  │ │ supervisor  │
│ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │ │ ├ gateway   │
│ │  :8080    │ │ │  :8080    │ │ │  :8080    │ │ │  :8080    │ │ │  :8080    │
│ └ storage   │ │ └ storage   │ │ └ storage   │ │ └ storage   │ │ └ storage   │
│    :7000    │ │    :7000    │ │    :7000    │ │    :7000    │ │    :7000    │
│  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │ │  s0 … s7    │
│ [/data]     │ │ [/data]     │ │ [/data]     │ │ [/data]     │ │ [/data]     │
└──────┬──────┘ └──────┬──────┘ └──────┬──────┘ └──────┬──────┘ └──────┬──────┘
       └───────────────┴─────── red interna (gRPC) ────┴───────────────┘
   gateway de cualquier nodo → storage de los 5:  Write · Search · Get · Status
   storage ↔ storage, un grupo Raft por shard:   RequestVote · AppendEntries
```

Hay **5 nodos**, cada uno un contenedor con **dos procesos** bajo un supervisor:
- **storage** (`python -m dvs.native.node`): aloja una **réplica de cada uno de los 8 shards**
  (s0…s7). Cada réplica es un miembro del grupo Raft de su shard, con su log en el disco del nodo
  (§3.3–§3.6);
- **gateway** (`uvicorn dvs.api.main_native:app`): la API HTTP del contrato. No tiene estado
  propio; solo guarda en caché quién lidera cada shard (§3.2).

El fallo de un nodo es el de sus dos procesos. Como los 5 nodos alojan réplicas de todos los
shards, cada shard tiene 5 réplicas en 5 nodos distintos, y su líder lo elige Raft: no hay un
reparto de liderazgos asignado de antemano.

| Nodo | Procesos | Puertos | Disco |
|---|---|---|---|
| `n1`…`n5`, un contenedor cada uno | supervisor; gateway; storage con las réplicas `s0`…`s7` | gateway `8080`, publicado solo en `127.0.0.1:8081`…`8085`; storage `7000`, solo en la red interna | volumen propio en `/data`: por shard `s{k}/raft.log` y `hardstate.json` (sin snapshots: el log no se compacta) |

**Canales:**

| Canal | Extremos | Protocolo | Mensajes |
|---|---|---|---|
| Cliente → gateway | SDK, CLI o HTTP → **cualquiera** de los 5 gateways | HTTP/JSON con API key | Las operaciones del contrato (§1.2), `/v1/health`, `/v1/metrics`, `/v1/admin/status` |
| Gateway → storage | El gateway de un nodo → el storage de **los 5** nodos | gRPC, servicio `ShardNode` | `Write`: un lote de escrituras de un shard, al líder. `Search`: la búsqueda de un shard, a una réplica, con nivel de consistencia y token. `Get`: un id, con nivel y token. `Status`: rol, término, líder conocido y posiciones de cada réplica del nodo |
| Storage ↔ storage | Las 5 réplicas de cada shard (8 grupos Raft independientes) | gRPC, servicio `Raft` | `RequestVote` (también la ronda de pre-voto) y `AppendEntries` (entradas y heartbeats) |
| Operador → storage | `python -m dvs.native.faults` dentro de un nodo | gRPC, servicio `Admin` | `InjectDelay` y `ClearFaults` (`DropPeers` solo lo usan los tests locales sin Docker): solo para experimentos, con `fault_injection.enabled` |

Todos los mensajes internos están definidos en `proto/dvs/v1/internal.proto` y llevan un campo de
versión; el codec (`src/dvs/native/codec.py`) traduce entre ellos y el modelo del núcleo. Los
vectores viajan como bytes `float32` little-endian.

**Plazos de cada canal.** Ninguna espera remota es ilimitada. Los valores son los de
`deploy/native/config.native.yaml` y del SDK, calibrados con mediciones en el Compose (RJ-04,
`experiments/results/f2/rj04-calibration/`): con ellos hubo **0 elecciones** en 10 minutos de
carga sostenida, tanto con la carga de la campaña como en la capacidad de búsqueda. La tabla
dice qué hace cada uno al vencer y por qué tiene ese valor:

| Plazo | Canal | Qué pasa cuando vence | Valor y justificación |
|---|---|---|---|
| `deadline_ms` de la búsqueda | Cliente → gateway | El gateway responde con los shards que tenga, marcando los que faltan (G8) | 300 ms por defecto (el cliente elige entre 50 y 5000) |
| Timeout de petición del SDK | Cliente → gateway | El SDK reintenta con el mismo `request_id`; si el gateway no contestó, lo aparta durante un enfriamiento creciente y prueba otro | 5 s; hasta 3 reintentos con espera de 0,05 a 1 s; enfriamiento de 1 a 10 s. Si todos los gateways responden 503 (una elección en curso), las esperas entre reintentos suman como mucho 0,35 s (0,05 + 0,1 + 0,2 s, con *jitter*): la aplicación ve el 503 reintentable de C1 en vez de esperar |
| Plazo por intento (`attempt`) | Gateway → storage | La búsqueda de ese shard se repite en otra réplica (*hedge*, como mucho uno por shard); gana la primera respuesta | 120 ms: por debajo de la capacidad repite menos del 2 % de las llamadas a un shard. Por encima, casi todas lanzan su *hedge*: la carga de las réplicas se duplica como mucho (§1.6) |
| Plazo de escritura (`write`) | Gateway → storage | 504: resultado desconocido, que el cliente resuelve reintentando (G2) | 2000 ms. El criterio, fijado antes de medir, era `max(1000 ms, 4 × p99,9)` con un tope de 2000 ms: con 200 ms de retraso de red en el líder el p99,9 de las escrituras fue 611 ms (4 × 611 = 2444, por encima del tope). El gateway da a la llamada un margen sobre ese plazo (`max(0,5 s, 25 %)`), así que espera hasta 2,5 s, también a un líder aislado por una partición, antes de responder 504 |
| Sondeo de `Status` | Gateway → storage | El gateway actualiza a qué réplica lidera cada shard; entre sondeos, una respuesta `not_leader` con pista lo corrige al momento. Si el líder murió no hay pista: el sondeo es la única fuente | cada 500 ms (1 s antes de RJ-04): +1 punto de CPU por nodo en reposo; 250 ms costaba +2,9 |
| Copia del mapa de líderes (`map_cache_ttl`) | Dentro del gateway | — | 0: el coordinador lee siempre el seguimiento de líderes, que está en memoria. Con 2 s (el valor de F1, donde protege una llamada al `Catalog`) el gateway seguía mandando escrituras a un líder muerto hasta 2 s después de conocer al nuevo |
| Heartbeat | Storage ↔ storage | El líder manda `AppendEntries` aunque no haya entradas, para que los seguidores no lo den por caído | cada 100 ms (2 *ticks* de 50 ms): 10 latidos por cada mínimo de elección |
| Timeout de elección (aleatorio en un rango) | Storage ↔ storage | Un seguidor que no oye al líder hace una ronda de pre-voto y, si una mayoría lo apoya, convoca una elección | aleatorio en [1000, 2000) ms: 0 elecciones espurias con carga sostenida. No se baja: los 5 nodos comparten CPU, y con los plazos de antes de RJ-04, 2 de las 8 ejecuciones de pares de RJ-05 (con fallos) tuvieron una elección de más (con los valores finales, 1 de 8: un voto dividido, §5.2) |
| Plazo por RPC de Raft | Storage ↔ storage | La llamada se da por perdida; el líder reintentará con el siguiente heartbeat | 500 ms |

## 2.2 Qué hacía Ray y quién lo hace ahora

La tabla parte del mapa de dependencias de la Fase 1
([`../fase1_ray/03_mapa_dependencias_middleware.md`](../fase1_ray/03_mapa_dependencias_middleware.md)),
que además registra qué hacía Ray realmente, medido con una sonda.

| Responsabilidad que asumía Ray | Quién la asume ahora | Cómo, y dónde está en el código |
|---|---|---|
| **Ejecución remota** (métodos de actor con `.remote()`) | gRPC explícito | Llamadas unarias gateway → storage (`src/dvs/native/transport.py`) y entre réplicas (`src/dvs/native/node/grpc_bus.py`); servidor en `src/dvs/native/node/server.py` |
| **Worker con estado** (actor `ShardReplica` en memoria) | El proceso storage de cada nodo | Una `ShardReplica` por shard (`src/dvs/native/replica.py`), con su log durable (`src/dvs/native/persistence/file_store.py`); al reiniciar, el estado se reconstruye reaplicando ese log (no hay snapshot local, §6) |
| **Directorio** (actores con nombre en el GCS) | Configuración estática | La lista de nodos y direcciones es la misma en todos (`nodes` en `config.native.yaml`, `src/dvs/config.py`); el líder de cada shard se aprende con `Status` y con las pistas `not_leader` (`src/dvs/native/leaders.py`) |
| **Quién manda en cada shard** (primario fijo elegido al arrancar por el actor `Catalog`; no cambiaba nunca) | Elección de Raft por shard | `src/dvs/native/raft/node.py`: términos, votos con pre-voto, y renuncia del líder que pierde la mayoría (*check quorum*); un líder por término (§3.4) |
| **Replicación** (el primario reenviaba en memoria a los backups) | Log de Raft persistente | Una escritura se confirma cuando está guardada con `fsync` en 3 de 5 réplicas (§3.4, §3.6) |
| **Placement** (placement groups `STRICT_SPREAD`) | Fijo en la configuración | Cada nodo aloja una réplica de cada shard (RF = 5 = número de nodos); no hace falta decidir dónde va nada en tiempo de ejecución |
| **Resultado remoto** (`ObjectRef`, `ray.get`, `ray.wait`) | La respuesta de la RPC | No hay trabajos largos: cada RPC devuelve su resultado con un plazo |
| **Esperas con plazo y cancelación** (`asyncio.wait_for` + `ray.cancel`, porque un timeout local no detenía el trabajo remoto) | Plazos de gRPC | Cada llamada lleva su plazo; cancelar la espera cancela la RPC en el otro extremo (`transport.py`). El *hedge* de búsquedas está en `src/dvs/coordinator/scatter_gather.py` |
| **Supervisión y reinicio** (`max_restarts`, que devolvía el actor con el estado **vacío**) | Supervisor del nodo + recuperación desde disco | El supervisor relanza el proceso que muere, con pausa creciente (`deploy/native/supervisor.py`); la réplica recarga su log, se pone al día con el líder y no sirve lecturas hasta estar lista (§3.5) |
| **Serialización** (pickle/Arrow, transparente) | Protobuf con versión | `proto/dvs/v1/internal.proto` y el codec (`src/dvs/native/codec.py`) |
| **Orden de las operaciones en el estado** (el buzón del actor; la sonda mostró que Ray **no** respeta el orden de llamadas a un actor async) | La réplica | Una tarea por réplica consume una cola acotada en orden, y un único hilo aplica las entradas confirmadas y sirve las lecturas (`replica.py`, §3.5) |
| **Detección de fallos** (`RayActorError` al llamar a un actor muerto) | Timeouts propios en tres niveles | Raft sospecha del líder por el timeout de elección; el gateway aparta temporalmente una réplica que no responde y repite en otra; el SDK aparta un gateway que no contesta (§3.1, §3.2) |
| **Límites de recursos** (`num_cpus`, `max_pending_calls`) | Colas y semáforos acotados | Cola de comandos por réplica, máximo de propuestas sin confirmar por grupo (más → `overloaded`), admisión y límite por clave en el gateway (más → 429) |
| **Observabilidad** (dashboard y logs de Ray) | Lo nuestro | Logs JSON de cada proceso con término, posición e ids (`src/dvs/obs.py`), `/v1/metrics`, `/v1/admin/status`, historias de clientes con su checker (`experiments/history_checker.py`) |
| **Autenticación de las conexiones** (token de Ray) | API key en la frontera | El gateway autentica a cada cliente (`src/dvs/api/auth.py`); la red interna se supone confiable (§1.5) |

## 2.3 Capacidades de Ray que no reconstruimos

La pregunta que guía la Fase 2 es qué capacidades distribuidas necesita realmente este
problema. Lo que Ray ofrecía y el problema no necesita no se reimplementa:

- **Scheduler general de tareas y placement dinámico.** El número de shards y de nodos es fijo y
  cada nodo aloja todos los shards: no hay nada que colocar en tiempo de ejecución.
- **Object store distribuido.** No hay objetos grandes intermedios que compartir entre procesos:
  una búsqueda devuelve k resultados por shard, que caben en la respuesta de la RPC.
- **Reconstrucción por linaje** (volver a ejecutar las tareas que produjeron un objeto perdido).
  El estado se recupera desde el log durable, y la máquina de estados es determinista: aplicar
  el mismo log da el mismo estado.
- **Autoscaling y altas y bajas de nodos.** La membresía es estática (D11): cambiarla exigiría
  reconfigurar los grupos Raft y mover shards, y el contrato no lo pide.
- **Reinicio de actores con estado vacío.** Lo sustituye algo más fuerte: el proceso vuelve con
  su disco y se pone al día, en lugar de volver vacío.
- **Dashboard, Ray Client y envío de trabajos.** Los reemplazan los logs JSON, las métricas, el
  estado de administración y el harness de experimentos.

Tampoco se implementan mecanismos que el diseño no necesita, cada uno justificado en el registro
de decisiones (§6): compactación del log, snapshots y su transferencia entre réplicas (el log
completo cabe en disco, y un nodo con 132 000 entradas ya arranca en 2,5 s), *gossip* (la
membresía es estática), *2PC* (no hay transacciones entre shards) y CRDT (Raft da un orden total
por shard).

## 2.4 Despliegue

El despliegue es un proyecto Docker Compose, `dvs-f2` (`deploy/native/docker-compose.yml`),
que se levanta con `make up-native` y se para con `make down-native`.

- **Un contenedor por nodo** (`n1`…`n5`), todos de la misma imagen
  (`deploy/native/Dockerfile`): Python 3.12, las dependencias con versiones fijadas
  (`deploy/native/constraints-image.txt`) y el código. **La imagen no lleva Ray**: su
  construcción falla si `ray` se puede importar. Una variante para redes lentas
  (`Dockerfile.offline`) reutiliza el entorno local y borra Ray de la copia.
- **El supervisor** (`deploy/native/supervisor.py`) arranca el storage y el gateway, escribe sus
  PID en `/run/dvs/{storage,gateway}.pid` y relanza el que muere, con una pausa que crece de
  0,5 s a 5 s. No relanza el storage si sale con código 2 (configuración inválida) o 3 (log
  corrupto): una réplica nunca vuelve vacía. La variable `DVS_STORAGE_IMPL` elige el storage:
  `real`, el nodo Raft de esta arquitectura y el valor por defecto, o `fake`, un storage sin Raft
  para probar el gateway por separado.
- **Un volumen por nodo** montado en `/data`: el log y el estado duro de cada shard. Sobrevive a
  que el contenedor muera y vuelva.
- **Red:** una red interna de Compose, donde cada nodo se llama por su nombre (`n1:7000`). Cada
  nodo tiene una **IP fija** en esa red (`172.30.207.11`…`.15`; la subred se cambia con `DVS_NET`
  si choca con otra) y todos los contenedores llevan los 5 nombres en `/etc/hosts`: un nombre se
  resuelve sin preguntar al DNS de Docker, también con el nodo parado, y un nodo reiniciado vuelve
  con la misma dirección. Con el DNS de Docker, un nodo reiniciado tardaba hasta 6 s en verse
  (§5.4). Solo los gateways se publican, y solo en `127.0.0.1`.
- **Salud:** el healthcheck de cada contenedor comprueba **solo su nodo**
  (`python -m dvs.native.probe`: su storage responde a `Status` y su gateway responde HTTP), para
  que la caída de un nodo no marque a los demás. `make up-native` espera además a que los 5
  gateways vean una réplica lista de cada shard (`deploy/native/check_cluster.py`).
- **Configuración:** un único fichero para todos los nodos (`deploy/native/config.native.yaml`).
  Cada proceso sabe quién es por `DVS_NODE_ID`. Ahí se fijan los shards (8), los parámetros de
  Raft, el disco (`fsync`), los plazos, los límites
  del contrato, la admisión, las colecciones y las API keys (§3.7).
- **Evidencia:** la carpeta `runs/` del repositorio se monta en cada contenedor; con
  `DVS_RUN_ID`, los logs de todos los procesos de una ejecución quedan juntos en
  `runs/<id>/logs/`. Los contenedores tienen `NET_ADMIN` para que el inyector de fallos pueda
  usar `tc netem` e `iptables` (`experiments/faults_native.py`).

Los 5 contenedores corren en una sola máquina: simulan dominios de fallo, pero comparten núcleo,
CPU y disco (§1.5).


---

# 3. Fichas por componente

Cada componente tiene la misma ficha: una tabla con su responsabilidad, ubicación, entradas,
salidas, estado que posee, dependencias y protocolo; y después cómo toma decisiones, por qué este
diseño, qué pasa ante su propio fallo y ante el de una dependencia, y la evidencia que lo respalda.
Los componentes del sistema en marcha son el cliente (§3.1), el gateway (§3.2), el proceso de
almacenamiento (§3.3), el consenso por shard (§3.4), la máquina de estados del shard (§3.5), el
almacenamiento persistente (§3.6), la configuración del clúster (§3.7) y el supervisor de cada nodo
(§3.8). Las herramientas de verificación, fuera del runtime, van en §3.9.

## 3.1 Cliente / SDK

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Dar a las aplicaciones el contrato (§1.2) sin que tengan que resolver lo difícil: generar el `request_id`, reintentar sin duplicar, cambiar de gateway cuando uno no contesta, guardar los tokens de `read_your_writes` y dejar una historia de cada operación. |
| **Ubicación** | En el proceso de la aplicación, fuera del clúster: `DVSClient` y `AsyncDVSClient` ([`client/client.py`](../../src/dvs/client/client.py)) y la CLI `dvs` ([`client/cli.py`](../../src/dvs/client/cli.py)). Una instancia por aplicación o hilo de carga. |
| **Entradas** | Las llamadas de la aplicación; la lista de gateways (`base_url` o `DVS_BASE_URL`, separada por comas) y la API key (`DVS_API_KEY`). |
| **Salidas** | Peticiones HTTP/JSON a un gateway; los resultados o un error tipado (`APIError`, `TransportError` con `maybe_applied`, `ProtocolError`); opcionalmente una historia JSONL, una línea por operación (`history_path`, `DVS_HISTORY_PATH`). |
| **Estado que posee** | Volátil y local: el último token por shard y por id (para `read_your_writes`), y la sospecha sobre cada gateway (hasta cuándo se salta y cuántos fallos seguidos lleva). No es autoritativo sobre nada del sistema. |
| **Dependencias** | Al menos un gateway alcanzable. |
| **Protocolo** | HTTP/JSON del contrato. Timeout por petición `timeout` (5 s); hasta `max_retries` reintentos (3) con espera exponencial con *jitter* (0,05 s a 1 s, `RetryPolicy`); enfriamiento de un gateway que no contesta de 1 s a 10 s (`FailoverPolicy`, [`client/retry.py`](../../src/dvs/client/retry.py)). |

**Cómo toma decisiones:**
- **Qué gateway.** Los usa por turnos, saltándose los que están en enfriamiento. Si todos lo
  están, prueba el que antes lo termina: una sospecha puede ser falsa y el cliente nunca deja de
  intentarlo.
- **Cuándo sospechar.** Solo cuando el gateway **no contesta** (conexión rechazada, cortada o sin
  respuesta en el timeout). Un 503, 504 o 429 significa que el gateway está vivo y el problema
  está detrás: se reintenta en el siguiente sin marcarlo. El enfriamiento se duplica con cada
  fallo seguido y se reinicia con la primera respuesta.
- **Cuándo reintentar.** Ante 429, 503, 504 o un fallo de transporte, siempre con el **mismo**
  `request_id`, en el mismo gateway o en otro.
- **Qué resultado registrar.** Una escritura es **desconocida** si cualquiera de sus intentos pudo
  llegar al clúster (timeout, corte después de enviar, 503 o 504), aunque el último intento fuera
  una conexión rechazada. Solo es `error` si ningún intento pudo aplicarla.

**Por qué este diseño:** la deduplicación por `request_id` (D07) hace seguro reintentar en
cualquier gateway, y los gateways no tienen estado propio (D15): por eso el punto de entrada se
replica 5 veces y el failover vive en el cliente, sin un balanceador que sería otro componente
único. La sesión de `read_your_writes` (los tokens) la lleva el cliente, así que cambiar de
gateway no la rompe. Coste: un cliente que no use el SDK tiene que hacer esto por su cuenta.

**Fallo propio:** si la aplicación cae, solo se pierden sus peticiones en curso. Una escritura en
vuelo queda con resultado desconocido; la aplicación la resuelve reintentándola con el mismo
`request_id` cuando vuelva.

**Fallo de una dependencia:** un gateway caído cuesta, como mucho, el timeout de un intento; luego
el cliente lo aparta y usa otro. Con los 5 gateways caídos agota sus reintentos y devuelve
`TransportError`.

**Evidencia:**
- `tests/unit/test_client_failover.py`: enfriamiento creciente, sospecha solo sin respuesta, mismo
  `request_id` en el reintento, historia con el gateway y los intentos fallidos, y resultado
  desconocido calculado sobre todos los intentos.
- `tests/unit/native/test_gateway_failover.py`: 5 gateways reales, 2 muertos con SIGKILL a mitad de
  carga sin duplicar ni perder escrituras; una respuesta perdida tras aplicarse se aplica una sola
  vez.

## 3.2 Gateway

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Ser la API HTTP del contrato: autenticar y autorizar, validar, limitar la carga, dirigir cada escritura al líder de su shard y repartir cada búsqueda entre los 8 shards con plazo, fusionando los resultados. |
| **Ubicación** | Un proceso por nodo, 5 en total (`uvicorn dvs.api.main_native:app`): montaje en [`native/gateway.py`](../../src/dvs/native/gateway.py), API en [`api/app.py`](../../src/dvs/api/app.py), coordinador en [`coordinator/`](../../src/dvs/coordinator/), transporte gRPC en [`native/transport.py`](../../src/dvs/native/transport.py) y seguimiento de líderes en [`native/leaders.py`](../../src/dvs/native/leaders.py). |
| **Entradas** | Peticiones HTTP de los clientes; las respuestas de `ShardNode` de los 5 storage; la configuración (A2) y su `DVS_NODE_ID`. |
| **Salidas** | Respuestas del contrato; `Write`, `Search`, `Get` y `Status` hacia los storage; logs JSON y métricas. |
| **Estado que posee** | Solo caché, volátil y no autoritativa: quién lidera cada shard (término incluido) y la sospecha local sobre réplicas que no responden. Nada que se pierda al reiniciar. |
| **Dependencias** | Los 5 storage (le basta, por shard, una réplica para leer y el líder para escribir); la configuración. |
| **Protocolo** | HTTP/JSON hacia fuera; gRPC (A3) hacia dentro, un canal por nodo con reconexión de 0,1 s a 1 s y keepalive HTTP/2 (ping cada 1 s: una conexión que una partición dejó muerta se cierra y se rehace en ~2 s). Los nombres de los nodos salen de `/etc/hosts`, con una IP fija por nodo (§2.4): un nodo reiniciado vuelve con la misma dirección y su nombre se resuelve aunque esté parado. Los canales vuelven a resolver el nombre como mucho cada 1 s (de RJ-09, cuando un nodo podía volver con otra IP), y un canal que llega a otro nodo se rehace sin cortar las llamadas que aún lleva (el viejo se cierra en segundo plano, con margen). Plazos: búsqueda `deadline_ms` (300 ms por defecto, de 50 a 5000); por intento `timeouts_ms.attempt` (120 ms); escritura `timeouts_ms.write` (2000 ms); sondeo de líderes `gateway.status_poll_ms` (500 ms); sospecha de una réplica `timeouts_ms.suspect_ttl` (2000 ms); el coordinador lee el seguimiento de líderes sin copia con caducidad (`timeouts_ms.map_cache_ttl` = 0). Valores calibrados en RJ-04 (§2.1). |

**Cómo toma decisiones:**
- **A quién escribe.** Al líder del shard según su caché. Si la réplica responde `not_leader` con
  una pista de un término mayor, actualiza la caché y reintenta (`gateway.leader_retry`, 1 vez).
  Sin líder conocido, prueba el nodo `s mod 5`. Si el plazo vence, devuelve 504: resultado
  desconocido (A4). Un líder que muere no deja pista: el gateway sigue recibiendo 503 de él hasta
  que el sondeo (cada 500 ms) le trae al nuevo, y desde ese momento escribe allí (RJ-04 quitó la
  copia del mapa que lo retrasaba hasta 2 s más).
- **A quién lee.** `eventual`, a cualquier réplica lista; `read_your_writes`, a una que haya
  aplicado el token, y si va atrasada redirige al líder sin esperar; `strong`, al líder, que
  confirma su liderazgo con una mayoría antes de leer.
- **Plazo y *hedge*.** Consulta los 8 shards **en paralelo**. Si un intento tarda más de
  `attempt`, lanza **un** intento más en otra réplica y gana la primera respuesta. Al vencer el
  plazo global cancela lo pendiente (la cancelación llega al servidor) y marca los shards que
  faltan con su motivo (`stale`, `unserved` o `unreachable`).
- **Fusión.** Une los top-k de cada shard por (`distance`, `id`), con el mismo desempate en todas
  partes ([`core/merge.py`](../../src/dvs/core/merge.py)).
- **Admisión.** Antes de trabajar: API key y permiso de la colección (401/403,
  [`api/auth.py`](../../src/dvs/api/auth.py)), límite por clave (`admission.rate_per_key`, 500/s,
  ráfaga 1000) y concurrencia acotada (64 búsquedas y 256 escrituras): lo que excede recibe 429.

**Por qué este diseño:** sin estado propio, cualquier gateway sirve cualquier petición y su
caída no pierde nada (D15); por eso hay 5 y no un coordinador único. Se reutiliza el
coordinador de la Fase 1 y solo cambia el transporte: el contrato y sus tests no cambian. La
caché de líderes puede estar desactualizada, y no pasa nada: la réplica que ya no lidera lo
dice y nombra al nuevo. Coste: tras un cambio de líder, la primera escritura paga un salto más.

**Fallo propio:** se reinicia vacío y reconstruye la caché con el primer sondeo de `Status`. Las
peticiones en curso se cortan: las escrituras quedan con resultado desconocido y el cliente las
reintenta en otro gateway (§3.1).

**Fallo de una dependencia:** una réplica lenta o caída se esquiva con el *hedge* y la sospecha
local (que solo reordena réplicas, nunca cambia roles). Un shard sin líder devuelve 503 en
escrituras durante la elección y sigue sirviendo `eventual` desde sus réplicas. Un shard sin
ninguna réplica a tiempo aparece en `missing_shards`, o 503 con `allow_partial: false`.
`/v1/health` responde 503 mientras algún shard no tenga una réplica lista. Una llamada de
`Status` fallida o cancelada (por ejemplo, al rehacer el canal de un nodo) deja a ese nodo como
desconocido hasta el siguiente sondeo, sin parar el sondeo: antes de RJ-09, esa cancelación lo
paraba y el gateway solo aprendía líderes por las pistas `not_leader`.

**Evidencia:**
- `tests/unit/native/transport/test_grpc_transport.py`: cada fila de A4 contra el clúster falso;
  un canal mal dirigido se retira sin cancelar las llamadas que lleva.
- `tests/unit/native/leaders/test_leaders.py`: término mayor, pistas sin término, lectura
  `strong` que sigue al líder nuevo, sondeo que sobrevive a una llamada cancelada.
- `experiments/results/f2/f2-rj09-three/`: tras 3 fallos y la vuelta de los nodos, los 5
  gateways aprenden el líder nuevo en 1,3 s (§5.5).
- `tests/unit/coordinator/`: *hedge*, redirección de `stale`, parciales marcados y plazos.
- `tests/unit/native/test_gateway.py`: el gateway nativo completo; la suite de contrato
  (`tests/contract/`) pasa sin cambios contra él.

## 3.3 Proceso de almacenamiento

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Alojar las réplicas de un nodo (una por shard) y conectarlas con el resto del sistema: atiende al gateway (escrituras, lecturas por nivel, estado), intercambia los mensajes de consenso con los otros 4 nodos, da el ritmo de los timeouts de Raft (*ticks*) y aplica la política de fallos del disco. |
| **Ubicación** | Un proceso por nodo, 5 en total: `python -m dvs.native.node` ([`node/__main__.py`](../../src/dvs/native/node/__main__.py), [`node/process.py`](../../src/dvs/native/node/process.py)). En el despliegue, comparte contenedor con el gateway de su nodo (A1, D19). |
| **Entradas** | Del gateway: `ShardNode.Write`, `Search`, `Get`, `Status`. De los otros nodos: `Raft.RequestVote` y `Raft.AppendEntries`. Del operador o de la campaña: `Admin.InjectDelay`, `DropPeers`, `ClearFaults` (solo con `fault_injection.enabled`). Al arrancar: la configuración (`DVS_CONFIG`, A2), su identidad (`DVS_NODE_ID`) y su directorio de datos. |
| **Salidas** | Las respuestas de A3/A4 a cada RPC. Hacia los pares: las peticiones de consenso de sus réplicas (`GrpcPeerBus`). Logs JSON con los eventos de A8. Códigos de salida: 0 (SIGTERM), 2 (configuración inválida o `node_id` desconocido), 3 (log corrupto), 70 (error de disco en marcha). |
| **Estado que posee** | Volátil: la `incarnation` (UUID nuevo en cada arranque), los ganchos de fallos activos y los canales gRPC. Durable, a través de sus réplicas: `<data_dir>/s{shard}/raft.log` y `hardstate.json` (A1), uno por shard. No es autoritativo sobre nada por sí mismo: cada réplica lo es solo de su copia, y lo confirmado lo decide el grupo Raft de cada shard. |
| **Dependencias** | Configuración estática (A2), disco local (A5, `FileLogStore`), red hacia los otros 4 nodos. |
| **Protocolo** | gRPC (A3), un canal reutilizado por par. Plazos: cada RPC de consenso, `raft.rpc_timeout_ms` (500 ms); cada llamada recibida trabaja dentro del plazo que trae el cliente menos un margen (10 %, como mucho 50 ms) para que la respuesta llegue antes de que venza (`server.budget`); una escritura respeta además el plazo del líder (`WriteRequest.timeout_ms`). Todos los mensajes llevan `version = 1`. Los canales llevan keepalive HTTP/2 (ping cada 1 s; el servidor lo admite): sin él, tras reparar una partición la conexión TCP abierta tardaba hasta 11 s en volver a transmitir (RJ-07). Cada llamada nombra su nodo destino (cabecera gRPC `dvs-to`): el nodo que no es ese destino la rechaza sin efecto y quien llama rehace el canal. Sin esto, cuando Docker dio a un contenedor reiniciado la IP vieja de otro nodo, el líder contó la respuesta de n1 como de n2 (§3.4). Desde la revisión de la fase, cada nodo tiene una IP fija y su nombre en `/etc/hosts` (§2.4): un nodo reiniciado conserva su dirección, dos nodos ya no pueden intercambiarlas y `dvs-to` queda como segunda defensa. Los canales siguen volviendo a resolver el nombre del par como mucho cada 1 s (con el valor de gRPC, 30 s, el líder tardó ~9 s en ver a nodos reiniciados con otra IP, RJ-09); con el DNS de Docker eso dejaba al canal sin dirección mientras el nodo estaba parado (§5.4), lo que ya no pasa con `/etc/hosts`. |

**Cómo toma decisiones:**
- **Traducción de A4.** La réplica decide cada caso y el servidor solo lo convierte en gRPC
  ([`node/server.py`](../../src/dvs/native/node/server.py)): cola llena → `RESOURCE_EXHAUSTED`;
  réplica parada o par descartado → `UNAVAILABLE`; sin respuesta de consenso a tiempo →
  `DEADLINE_EXCEEDED`; petición mal formada, shard desconocido o emisor que no es un par →
  `INVALID_ARGUMENT`; `not_leader` / `not_ready` → respuesta con ese estado y la pista del líder.
- **Quién habla de consenso.** Una petición de consenso solo se acepta de un nodo de la
  configuración (`candidate_id` o `leader_id`).
- **Ritmo.** Un *ticker* reparte un tick a cada réplica cada `raft.tick_ms` (50 ms), programado
  con el reloj monotónico sin acumular deriva. Si el proceso se retrasa, los ticks perdidos se
  descartan en vez de dispararse en ráfaga: un tick perdido solo alarga un timeout, que es la
  dirección segura.
- **Envíos a los pares.** Cada petición de consenso es un RPC independiente con plazo; si falla
  o vence, es un mensaje perdido y Raft lo reenvía en el siguiente latido. Como mucho 1024 en
  vuelo por par; el resto se descarta (D13). Un par que deja de responder se registra una vez
  por racha (`raft.peer_unreachable` / `raft.peer_recovered`).
- **Arranque y parada.** Carga cada réplica desde su disco antes de escuchar; con un log
  corrupto no arranca (salida 3). Con SIGTERM deja de hacer ticks, para las réplicas (lo
  pendiente se responde como resultado desconocido o no disponible) y deja terminar las llamadas
  en curso un segundo.

**Por qué este diseño:**
- **Un proceso por nodo, no uno por réplica.** Con 5 nodos y S = 8 serían 40 procesos: más
  memoria y un despliegue más complejo, sin ganar aislamiento de fallos (un nodo cae entero de
  todas formas). Coste: las 8 réplicas comparten el GIL de Python (ver §3.5).
- **asyncio para la red, hilos para el disco y el cálculo.** El bucle de eventos solo hace E/S;
  el `fsync` y la búsqueda van a hilos, para que una búsqueda larga no retrase los latidos
  (lección del directorio bloqueante de Ray en la Fase 1, `fase1_ray/03`).
- **Respuestas de consenso síncronas (A3).** `AppendEntries` devuelve su `AppendReply` en la
  misma llamada, aunque el núcleo de Raft produce las respuestas como mensajes de salida. El
  servidor empareja cada respuesta con su petición mediante una cola FIFO por (par, tipo); es
  correcto porque el núcleo responde exactamente una vez y en orden a cada petición, y un test de
  propiedad lo fija. Alternativa descartada: que la respuesta viaje como otra petición, que
  habría cambiado A3 y duplicado conexiones.
- **Error de disco = crash (C4-1).** Tras un `fsync` fallido no se sabe qué quedó en disco;
  seguir vivo es el error del "fsyncgate" de PostgreSQL (2018). Detenerse lo convierte en un
  fallo de proceso, que el diseño ya tolera.

**Fallo propio:**
- **Crash o `kill -9`.** Sus pares ven `UNAVAILABLE` o vencimientos y tratan sus mensajes como
  perdidos. En cada shard que lideraba, las otras 4 réplicas eligen líder nuevo: la primera
  escritura aceptada llega 1,1–1,5 s después del `kill -9` con los tiempos de producción (R-15).
  Lo confirmado no se pierde: estaba persistido en una mayoría.
- **Reinicio.** Nueva `incarnation`; carga su log del disco (0,33 s para 132 000 entradas) y
  todas sus réplicas quedan **no listas** hasta alcanzar lo que el líder había comprometido: en
  2,5 s las 8 estaban listas (R-16). Mientras tanto responde `unserved` a las lecturas.
- **Error de disco en marcha.** Sale con código 70 sin responder nada que dependa de esa
  escritura (C4-1); los otros 4 nodos siguen (R-15, con `RLIMIT_FSIZE`).
- **Log corrupto al arrancar** (un registro dañado con registros válidos detrás). No arranca
  (salida 3) y queda caído: cuenta como uno de los dos fallos tolerados. **No** se repara
  borrando su directorio: una réplica vacía vota y podría elegir a un líder sin una escritura
  confirmada. Perder el disco queda fuera del modelo (§1.4, §3.6).
- **Lento o sobrecargado.** Sus colas acotadas rechazan con `RESOURCE_EXHAUSTED`; el gateway
  prueba otra réplica en las lecturas y devuelve 429 en las escrituras. Una lectura cuyo
  solicitante ya se fue no se calcula (§3.5).

**Fallo de una dependencia:**
- **Un par caído o particionado:** sus RPC fallan rápido o por plazo; mensajes perdidos. Con
  hasta 2 pares caídos, cada shard conserva mayoría.
- **Disco lento:** cada `Ready` tarda más en persistirse; los eventos que llegan mientras tanto se
  agrupan en el siguiente (un solo `fsync` para todas las propuestas acumuladas: *group commit*
  sin código extra).
- **Configuración incoherente o `node_id` ajeno:** no arranca (salida 2).

**Evidencia:**
- `tests/unit/native/node/test_node_grpc.py`: 5 nodos con gRPC real y el transporte del gateway
  como cliente (cada respuesta de A4 vista desde los dos extremos; reinicio desde disco; disco
  que falla → 70; `Admin` deshabilitado).
- `tests/unit/native/node/test_node_main.py`: el ejecutable como subproceso (SIGTERM → 0,
  `node_id` desconocido → 2, log corrupto → 3).
- `make test-native` (`tests/integration/native/`): 5 procesos reales con `fsync`, `kill -9`,
  reinicio, partición 2|3 y error de disco real.
- `make perf-native`: rendimiento y recuperación (§3.5, cifras de R-16).

## 3.4 Consenso por shard

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Para cada shard, ordenar sus escrituras en un historial único (el log), confirmar cada entrada solo cuando está persistida en una mayoría (3 de 5), elegir un líder por término, poner al día y reconciliar réplicas atrasadas o divergentes, y saber, para una lectura `strong`, que se sigue siendo líder. |
| **Ubicación** | Una instancia por réplica: 8 grupos de 5, 40 instancias en el clúster. El núcleo es una librería pura sin red, disco, reloj ni azar propios ([`native/raft/node.py`](../../src/dvs/native/raft/node.py), `RaftNode`); lo ejecuta el *driver* de cada réplica ([`native/replica.py`](../../src/dvs/native/replica.py)). |
| **Entradas** | `tick()` (paso del tiempo), `step(mensaje)` (`VoteRequest`/`VoteReply` con `pre_vote`, `AppendRequest`/`AppendReply` con `read_ctx`), `propose(comando)` (una escritura serializada) y `read_index(ctx)` (una lectura `strong`). |
| **Salidas** | Un `Ready`: lo que hay que persistir (`hard_state`, `truncate_from`, `entries`), los mensajes a enviar, las entradas comprometidas a aplicar en orden, las lecturas `strong` ya confirmadas (o descartadas), el cambio de rol y los eventos de A8 (`raft.election_started`, `raft.stepped_down`, `raft.truncated`, …). |
| **Estado que posee** | **Durable** (A5): término actual, voto de ese término y el log completo. **Volátil**: rol, líder conocido, índice comprometido y aplicado, `next_index`/`match_index` por seguidor, temporizadores y rondas de lectura. Lo autoritativo es lo comprometido por la mayoría, nunca una réplica sola. |
| **Dependencias** | El almacenamiento durable de su réplica (A5), los mensajes que el proceso le entrega y un generador aleatorio para los timeouts de elección. |
| **Protocolo** | Raft (Figura 2 del artículo) con pre-voto, *check quorum*, ReadIndex y retroceso rápido, sobre los mensajes de A3. Latido cada 100 ms; elección con timeout aleatorio en [1, 2) s; RPC con plazo de 500 ms; hasta 256 entradas por `AppendEntries` y 1000 propuestas sin comprometer por grupo. Un voto o una copia solo cuentan si los da el nodo al que se pidieron: los mensajes van por nombre de nodo y el receptor comprueba que es él (§3.3); si no, un mismo nodo podría contar dos veces y romper la mayoría. |

**Cómo toma decisiones:**
- **Elección.** Un seguidor que pasa un timeout de elección sin oír a un líder hace primero una
  **ronda de pre-voto** (C3-1): pregunta si le votarían, sin subir su término. Un par concede el
  pre-voto solo si el candidato tiene un log al menos tan actualizado como el suyo **y** él mismo
  no ha oído a un líder en el último mínimo de elección. Solo con mayoría de pre-votos sube el
  término y pide votos reales: un voto por término, persistido antes de responder.
- **Confirmación.** El líder cuenta su propia copia solo cuando ya está persistida, y compromete
  por mayoría **solo entradas de su término** (regla de la Figura 8); las anteriores quedan
  comprometidas indirectamente. Por eso un líder nuevo añade primero una entrada vacía (no-op).
- **Reconciliación.** Un seguidor rechaza un `AppendEntries` cuyo `prev_log_index/term` no
  coincide; el líder retrocede saltando términos enteros (pista `conflict_index`/`conflict_term`).
  Si hay entradas en conflicto, el seguidor las **trunca** (`raft.truncated`) y adopta las del
  líder. Una entrada comprometida no se trunca nunca (aserción en el núcleo).
- **Renuncia (C3-2).** Un líder que pasa un mínimo de elección sin respuesta de una mayoría
  renuncia solo (`raft.stepped_down`, `reason = check_quorum`). Así un líder aislado deja de
  aceptar escrituras y el cliente ve `not_leader` en lugar de un 504.
- **Resultado de una propuesta** (`ProposalTracker`): confirmada solo si se aplica **su propia**
  entrada (mismo índice y término); si el líder pierde el liderazgo o la entrada se trunca, el
  resultado es **desconocido**, nunca "fallido": pudo comprometerse con el líder siguiente.
- **Lectura `strong` (ReadIndex).** El líder fija como posición de lectura su índice comprometido,
  confirma que sigue siendo líder con una ronda de latidos posterior a la petición (eco de
  `read_ctx` de una mayoría) y avisa cuando lo aplicado alcanza esa posición. Antes necesita
  tener comprometida su no-op. Mientras haya rondas pendientes, cada latido lleva la más reciente:
  si se pierde una respuesta, la del latido siguiente la sustituye (una respuesta a una ronda
  confirma todas las anteriores). Si no se reúne la mayoría antes del plazo de la lectura, no hay
  respuesta: el `get` da 503 y la búsqueda marca el shard como `unserved`, nunca datos atrasados
  (`test_read_index.py::test_a_lost_reply_of_a_read_round_is_made_up_by_the_next_heartbeat`).
- **Contrato del driver.** Con cada `Ready`: persistir (primero `hard_state`, luego truncado,
  luego entradas) → enviar → aplicar → resolver propuestas y lecturas → `advance()`. Persistir el
  término y el voto **antes** que las entradas garantiza que un crash entre dos escrituras nunca
  deja en disco entradas de un término que el estado persistido no alcanza.

**Por qué este diseño:**
- **Raft por shard con 5 réplicas (D05)** frente a un plano de control más primario-backup (el
  esquema de las conferencias): un solo protocolo que resuelve elección, *fencing* (el término),
  replicación, puesta al día y truncado. Con 5 réplicas, cualquier par de fallos deja mayoría. El
  coste por escritura es el mismo (una ida y vuelta a la mayoría); el coste real son 5 copias.
- **Núcleo puro y determinista.** Sin E/S ni reloj propios, todo el protocolo se prueba sin
  sleeps: una red simulada con semilla reproduce cualquier ejecución, y un comprobador de
  invariantes se ejecuta en cada tick.
- **Pre-voto y *check quorum*** (C3-1, C3-2): una réplica aislada no infla su término, así que al
  volver no derriba a un líder sano; y un líder zombi no bloquea los pre-votos de la mayoría.
- **El log no se compacta (A5).** Con la escala del proyecto cabe entero en disco y en memoria, así
  que no hace falta `InstallSnapshot`: un nodo atrasado se pone al día con `AppendEntries`
  normales. Coste: la memoria y el tiempo de arranque crecen con la historia (medido en R-16).
- **Sin cambio de membresía ni transferencia de liderazgo.** Los miembros son fijos por
  configuración (D11). Un nodo perdido para siempre deja el grupo con 4 réplicas hasta que vuelva.

**Fallo propio:**
- **Cae el líder de un shard.** Sus seguidores dejan de oír latidos; tras el timeout (1–2 s), el
  pre-voto y la elección, hay líder nuevo con término mayor. Medido: primera escritura aceptada
  1,1–1,5 s después del `kill -9` (R-15); en la simulación, nuevo líder p99 en 77 ticks. Durante la
  ventana, las escrituras de ese shard reciben 503 reintentable (C1) y las búsquedas siguen.
- **Cae un seguidor.** Nada que hacer mientras queden 3: la mayoría sigue confirmando. Al volver,
  el líder le reenvía lo que falta.
- **Líder aislado en la minoría.** No compromete nada nuevo; renuncia solo; sus entradas sin
  confirmar se truncan al reparar la red. Comprobado con procesos reales (R-15, partición 2|3).
- **Votos divididos.** Nadie gana; los timeouts aleatorios separan el siguiente intento.

**Fallo de una dependencia:**
- **Disco:** una escritura durable que falla detiene el proceso (C4-1, §3.3); un crash entre dos
  escrituras de un `Ready` deja un estado del que se arranca bien (hard state primero).
- **Red:** pérdidas, duplicados, retrasos y reordenamiento no cambian lo comprometido (Log
  Matching); en una partición solo el lado con mayoría compromete.

**Evidencia:**
- Tests del núcleo (`tests/unit/native/raft/`): tests guionizados de cada regla; 8 escenarios en red simulada; fuzz con
  comprobador de invariantes en cada tick (Election Safety, Log Matching, Leader Completeness,
  State Machine Safety) con 500 semillas sin violaciones (`make test-raft-long`); 3 mutaciones
  deliberadas que el comprobador detecta (`tests/unit/native/raft/test_mutations.py`).
- Con procesos reales (`make test-native`): `kill -9` del líder sin perder escrituras confirmadas,
  partición 2|3 con renuncia por `check_quorum`, truncado (`raft.truncated`) y ninguna elección
  al reparar.
- Orden de persistencia: `test_a_crash_between_the_writes_of_one_ready_leaves_a_store_that_restarts`.

## 3.5 Máquina de estados del shard

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Convertir el log comprometido de un shard en el estado que ven los clientes: vectores, metadatos y tabla de deduplicación. En el líder, decidir qué escrituras se proponen; en cualquier réplica, servir las lecturas según el nivel pedido y decidir cuándo está **lista** para servir. |
| **Ubicación** | Una por réplica, dentro del proceso de almacenamiento. El estado es el `ShardCore` de la Fase 1 ([`core/shard_core.py`](../../src/dvs/core/shard_core.py), [`core/vector_store.py`](../../src/dvs/core/vector_store.py)), sin cambios de comportamiento; las reglas de la réplica están en [`native/replica.py`](../../src/dvs/native/replica.py). Cada réplica tiene **un hilo propio** para aplicar y leer. |
| **Entradas** | Las entradas comprometidas, en orden (del consenso). Lotes de escrituras de un shard (en el líder). Búsquedas y `get` con `consistency` y, en `read_your_writes`, la posición mínima del token. |
| **Salidas** | Por cada escritura, su resultado (`ok` con el token `{shard, seq}`, `already_exists`, `not_found`, `idempotency_conflict`) o `deadline_exceeded` si el resultado es desconocido. Por cada lectura: `ok` con su posición aplicada, `stale`, `unserved` o `not_leader` con pista (A4). |
| **Estado que posee** | Vectores (float32), metadatos, versión de cada id (el índice de la escritura vigente), tabla de deduplicación `(colección, id, request_id) → (huella, resultado)` y posición aplicada. Todo se **deriva del log**: no se persiste aparte; tras un reinicio se reconstruye reaplicando el log, sin snapshot local (J-07 descartada: con 132 000 entradas, 2,5 s hasta estar lista). |
| **Dependencias** | El consenso de su shard (§3.4), que le entrega entradas comprometidas y confirma el liderazgo para `strong`. |
| **Protocolo** | Llamadas locales dentro del proceso. El comando de cada entrada es el `WriteOp` de A3 serializado en protobuf; una entrada vacía es la no-op del líder. |

**Cómo toma decisiones:**
- **Escrituras, en el líder** (sin esperas entre la comprobación y la propuesta):
  - si no es líder → `not_leader` con la pista; si es líder pero aún no está listo → `not_ready`;
  - una operación de otro shard → `invalid_argument` sin proponerla;
  - `request_id` ya **aplicado** → el resultado original con el mismo token; **en vuelo** con la
    misma huella → espera el mismo resultado; con otra huella → `idempotency_conflict` (D07);
  - si no, la propone y espera, con plazo, a que se aplique **su** entrada. Si el plazo vence o se
    pierde el liderazgo → `deadline_exceeded` (resultado desconocido): sigue en vuelo, y un
    reintento con el mismo `request_id` la encuentra.
  - Si una escritura entra dos veces al log (reintentos cruzados con un cambio de líder), la
    aplicación detecta el duplicado y devuelve a las dos el resultado y el token del primero.
- **Lecturas:**
  - réplica no lista → `unserved`, en cualquier nivel;
  - `eventual` → el estado aplicado de esta réplica, con su posición;
  - `read_your_writes` → si la posición aplicada no alcanza el token, `stale` **de inmediato**, sin
    esperar (D08): el gateway prueba otra réplica o el líder;
  - `strong` → solo en el líder, con ReadIndex (§3.4) y esperando a tener aplicada la posición de
    lectura, todo dentro del plazo; un seguidor responde `not_leader`, y un líder que no confirma
    a tiempo, `unserved`. Nunca un estado sin confirmar.
  - La búsqueda y la posición que se devuelve se leen en el mismo turno del hilo: la respuesta
    describe exactamente el estado buscado.
  - Una lectura cuyo solicitante ya se fue (plazo vencido o *hedge* perdedor) **no se calcula**.
- **"Lista"**: tras arrancar, un seguidor fija como objetivo el índice comprometido del primer
  líder que oye y queda lista cuando lo ha aplicado **y** ha aplicado alguna entrada del término de
  ese líder; un líder, al aplicar su no-op. La segunda condición hace falta porque un líder solo sabe
  hasta dónde llega lo confirmado cuando compromete una entrada de su término: uno que también
  acaba de arrancar anuncia un 0. Una vez lista, solo un
  reinicio la devuelve a "no lista": una réplica en la minoría de una partición sigue sirviendo
  `eventual` sin límite de tiempo, con su posición en cada respuesta (C4-2).

**Por qué este diseño:**
- **Un solo hilo por réplica (D12).** Aplicar y leer de una en una da a cada lectura un estado
  coherente sin locks: nunca vector nuevo con metadatos viejos (G3). Es el mismo modelo que el
  actor de la Fase 1, así que `ShardCore` no cambia entre fases.
- **Deduplicación dentro del estado replicado (D07).** Al aplicarse desde el log, sobrevive a
  reinicios y a cambios de líder sin mecanismo extra.
- **No esperar en `read_your_writes`.** Si la réplica esperara dentro de la lectura, en un solo
  hilo bloquearía justo la aplicación que espera.
- **"Lista" solo tras alcanzar al líder.** Es la lección del experimento E1 de la Fase 1: Ray
  reiniciaba el actor vacío y, sin esta marca, una búsqueda habría perdido datos sin decirlo.
- **Coste medido (R-16).** Las 8 réplicas de un nodo comparten el GIL. El índice exacto calcula
  las distancias dimensión a dimensión, para que sean bit a bit iguales en todas las réplicas, y
  solo libera el GIL dentro de cada operación de NumPy: en la práctica, las búsquedas de un nodo
  se calculan en serie. Con 100 000 vectores, una búsqueda dentro de la réplica tarda p99 11 ms y
  el clúster de 5 contenedores da hasta ~27 búsquedas/s sin parciales y ~34 con alguno (RJ-04);
  el objetivo declarado es 25 búsquedas/s con p99 ≤ 200 ms (§1.6). Por encima, el contrato
  degrada como promete: parciales marcados dentro del plazo, sin elecciones ni escrituras
  perdidas. Las escrituras de una réplica esperan detrás de sus búsquedas (y al revés).

**Fallo propio:**
- **Reinicio.** El estado se reconstruye aplicando el log desde el principio; hasta alcanzar al
  líder, la réplica responde `unserved` y no puede servir datos incompletos.
- **Una búsqueda muy lenta** retrasa las aplicaciones de **ese** shard en esa réplica; los demás
  shards del nodo y los latidos no se ven afectados.
- **Una entrada comprometida ilegible** (no decodifica) es corrupción: detiene el proceso, igual
  que un error de disco.

**Fallo de una dependencia:**
- **Sin líder (elección en curso):** las escrituras reciben `not_leader` sin pista o `not_ready`
  (503 reintentable en el gateway); las lecturas `eventual` siguen.
- **Liderazgo perdido con escrituras en vuelo:** todas `deadline_exceeded` (desconocido).
- **Réplica aislada de la mayoría:** sigue en `eventual` (cada vez más atrasada), `stale` en RYW, y
  `strong` no se sirve.

**Evidencia:**
- `tests/unit/native/node/test_replica_writes.py`: un test por requisito de escritura, incluido el
  duplicado que entra dos veces al log y la pérdida de liderazgo con escrituras en vuelo.
- `test_replica_reads.py`: cada nivel, `stale` inmediato, `strong` en seguidor y en líder
  aislado, réplica aislada que sigue en `eventual`, "lista" tras reiniciar una réplica, las 5 a la vez
  (`test_when_every_replica_restarts_none_is_ready_with_an_empty_state`) y dos con el líder viejo
  reelegido (`test_two_restarted_replicas_wait_even_if_the_old_leader_wins_again`).
- `test_replica_runtime.py`: lecturas concurrentes con escrituras sin mezclas, búsqueda lenta que no
  frena el nodo, lecturas abandonadas que no se calculan, cada fila de A4.
- `make test-native` y `make perf-native` (cifras de arriba).

## 3.6 Almacenamiento persistente

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Guardar el estado de Raft de cada réplica de forma que nada devuelto como guardado se pierda en un crash: el log de entradas y el estado duro (término y voto). No hay snapshot local: el log no se compacta (§6). |
| **Ubicación** | Dentro del proceso storage, una instancia por réplica: `FileLogStore` ([`persistence/file_store.py`](../../src/dvs/native/persistence/file_store.py)), que cumple la interfaz `RaftLogStore` (A5). En disco, `<data_dir>/s{shard}/`. |
| **Entradas** | Del hilo de disco de la réplica: `append`, `truncate_from`, `save_hard_state` y, al arrancar, `load`. |
| **Salidas** | El estado recuperado al arrancar (estado duro y entradas) o `CorruptLogError`. |
| **Estado que posee** | Durable: `raft.log` (registros `[longitud u32 · CRC32 u32 · índice u64 · término u64 · comando]`, little-endian) y `hardstate.json`. Es autoritativo sobre la copia de **su** réplica; lo confirmado lo decide el grupo (§3.4). |
| **Dependencias** | El sistema de archivos local y su `fsync`. |
| **Protocolo** | Llamadas síncronas que vuelven solo cuando lo escrito es durable: **un `fsync` por llamada**, no por entrada (`storage.fsync`, activado). `hardstate.json` se reemplaza de forma atómica: archivo temporal, `fsync`, `rename` y `fsync` del directorio. |

**Cómo toma decisiones:**
- **Al arrancar**, lee el log registro a registro y comprueba cada CRC. Si el final está roto y
  después no hay ningún registro válido, es una **cola rota** de una escritura que no terminó:
  la corta en disco y sigue (nunca se devolvió como guardada). Si después del registro dañado
  hay registros válidos, es **corrupción**: lanza `CorruptLogError` y la réplica no arranca
  (salida 3 del proceso).

**Por qué este diseño:** Raft solo es seguro si un voto o una entrada aceptada sobreviven a un
crash, así que la réplica no responde hasta que vuelve el `fsync` (§3.3). Un `fsync` por llamada
deja que la réplica agrupe en una llamada todo lo acumulado (*group commit*). Medido en un
contenedor sobre un volumen con nombre, como `/data`: un `append` de 1 entrada con `fsync` tarda
0,41 ms de mediana, y uno de 64 entradas, 0,61 ms; sin `fsync`, todo queda por debajo de 0,2 ms
([`experiments/results/f2/j06-fsync/`](../../experiments/results/f2/j06-fsync/)). Casi todo el
coste es el `fsync`, y meter muchas entradas en uno cuesta casi lo mismo que una: el *group
commit* natural basta. El log no se compacta y no hay snapshot local (A5; §6): unas 12 500
entradas por shard caben en disco y en memoria, un nodo con 132 000 entradas está listo en 2,5 s,
y uno atrasado se pone al día con `AppendEntries` normales, sin transferir snapshots.

**Fallo propio:**
- **Crash del proceso o del contenedor** a mitad de una escritura: queda una cola rota que se
  corta al arrancar, sin perder nada devuelto como guardado. Esa regla supone fallos de proceso
  o de contenedor: tras un corte de luz, un disco que reordene escrituras podría dejar un daño
  con registros válidos detrás. Entonces se trata como corrupción y la réplica no arranca, pero
  no pierde nada confirmado.
- **Log corrupto:** la réplica queda caída a propósito. Arrancarla con el disco vacío **no es
  seguro**: votaría sin recordar lo que aceptó y podría ayudar a elegir un líder al que le falta
  una escritura confirmada. Perder o corromper el disco queda fuera del modelo crash-recovery
  (§1.5); esa réplica cuenta como un fallo.
- **Error de escritura en marcha** (incluido el `fsync`): el proceso termina como si cayera
  (salida 70), porque ya no puede garantizar lo que responde.

**Fallo de una dependencia:** un disco lento alarga cada `Ready`; lo que llega mientras tanto se
agrupa en el siguiente `fsync`.

**Evidencia:**
- `tests/unit/native/persistence/test_file_store.py`: el contrato de A5, un corte en cada byte de
  la última entrada, `kill -9` de un subproceso en mitad de escrituras, un espía que comprueba cada
  `fsync`, corrupción en cada campo y una comparación con un modelo en memoria (Hypothesis).
- `python -m experiments.fsync_cost` (`tests/unit/test_fsync_cost.py`): el coste del `fsync` con
  el log real, en el anfitrión y en el contenedor.

## 3.7 Configuración de clúster

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Decir a cada proceso cómo es el clúster: qué nodos hay y en qué direcciones, cuántos shards, los parámetros de Raft, del disco y del gateway, los plazos y límites, las colecciones y las API keys. Es el **directorio** del sistema. |
| **Ubicación** | Un fichero YAML, el mismo en los 5 nodos (`deploy/native/config.native.yaml`, A2), cargado y validado por [`config.py`](../../src/dvs/config.py). No hay ningún proceso de configuración. |
| **Entradas** | El fichero (`DVS_CONFIG`); la identidad del proceso (`DVS_NODE_ID`); opcionalmente `DVS_DATA_DIR`, que sustituye a `storage.data_dir`. |
| **Salidas** | Una configuración validada, o un error y el proceso no arranca (el storage sale con código 2). |
| **Estado que posee** | Ninguno en ejecución: se lee al arrancar. |
| **Dependencias** | Ninguna. |
| **Protocolo** | Se distribuye con el despliegue (el Compose monta el fichero en cada contenedor, solo lectura). |

**Cómo toma decisiones:** valida al cargar y rechaza lo incoherente antes de que haga daño:
- el factor de replicación tiene que ser igual al número de nodos (`replication_factor = 5`), y
  el quórum de escritura, la mayoría (`write_quorum: null`): otro valor se rechaza;
- los `node_id` (`[a-z0-9_-]{1,64}`) y las direcciones `host:puerto` tienen que ser válidos y
  únicos, y `DVS_NODE_ID` tiene que ser uno de ellos;
- los tiempos de Raft se comprueban en *ticks* redondeados, igual que los cuenta el núcleo: el
  latido tiene que ser menor que el timeout mínimo de elección, y este menor que el máximo;
- las API keys se guardan como `sha256`, nunca en claro.

**Por qué este diseño:** con 5 nodos fijos, todos pueden conocer el mapa completo desde el
arranque, y descubrirlo en ejecución (registro, *gossip*) añadiría otra fuente de verdad que
también puede fallar (D11). La identidad lógica de un nodo (`node_id`) es estable; cada arranque
de un proceso tiene una `incarnation` nueva, así que los logs y `Status` distinguen un proceso
reiniciado del anterior. Coste: cambiar los nodos o los shards exige parar y redistribuir el
fichero; el contrato no pide hacerlo en caliente.

**Fallo propio:** no hay proceso que pueda caer. Un fichero inválido o un `node_id` que no está en
él impiden arrancar a ese proceso, de forma visible (salida 2), en lugar de dejarlo funcionando con
una visión distinta del clúster.

**Fallo de una dependencia:** no aplica.

**Evidencia:**
- `tests/unit/test_config.py` y `tests/unit/test_config_native.py`: cada regla de validación,
  incluidas las de los *ticks* y `DVS_DATA_DIR`.
- `tests/unit/native/node/test_node_main.py`: `node_id` desconocido → salida 2.

## 3.8 Supervisor del nodo

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Mantener en marcha los dos procesos de su nodo: arranca el storage y el gateway, relanza al que muere y guarda sus PID. No participa en ninguna petición ni en el consenso. |
| **Ubicación** | El proceso principal de cada contenedor, 5 en total: `python deploy/native/supervisor.py` ([`supervisor.py`](../../deploy/native/supervisor.py)). |
| **Entradas** | Variables de entorno (`DVS_NODE_ID`, `DVS_STORAGE_IMPL`, `DVS_GATEWAY_PORT`, `DVS_PID_DIR`), los códigos de salida de sus procesos y SIGTERM (`docker stop`). |
| **Salidas** | Los dos procesos; `/run/dvs/{storage,gateway}.pid`; logs JSON (`process.started`, `process.restart`, `process.given_up`). |
| **Estado que posee** | Solo volátil: cuánto esperará antes del próximo relanzamiento de cada proceso. |
| **Dependencias** | Ninguna remota: no habla con otros nodos. |
| **Protocolo** | Señales y códigos de salida del sistema operativo. |

**Cómo toma decisiones:**
- **Relanzar.** Un proceso que termina se relanza tras una pausa de 0,5 s, que se duplica con cada caída
  seguida hasta 5 s y vuelve a 0,5 s si el proceso aguantó 10 s: un proceso que cae al arrancar no
  consume la CPU del nodo.
- **No relanzar.** Un storage que sale con 2 (configuración inválida) o 3 (log corrupto) se queda
  parado: reintentarlo no lo arregla, y volver con el disco vacío no es seguro (§3.6). El gateway sigue,
  y el contenedor aparece como no sano.
- **Parar.** Con SIGTERM deja de relanzar, avisa a los dos con SIGTERM y, si no terminan en 10 s, los mata.

**Por qué este diseño:** un nodo del sistema es un contenedor con dos procesos, y Docker solo vigila el
principal. Sin supervisor, la caída del gateway dejaría el nodo a medias, o habría que tirar los dos. Es lo
que hacía Ray con `max_restarts`, con una diferencia: el proceso vuelve con su disco y se pone al día, no
vacío (§2.2). Es código propio y corto, para no añadir una dependencia por un bucle.

**Fallo propio:** si muere, el contenedor se para con sus dos procesos: es la caída de ese nodo, que el
diseño ya cubre (§5.1), y Docker lo vuelve a arrancar (`restart: unless-stopped`).

**Fallo de una dependencia:** no tiene dependencias remotas. Si un proceso no arranca nunca, lo sigue
intentando cada 5 s y el healthcheck del nodo lo delata.

**Evidencia:**
- `tests/unit/native/test_native_deploy.py`: pausas crecientes y su reinicio, un proceso matado que
  vuelve con otro PID, códigos que no se reintentan y parada de los dos procesos.
- En el Compose, un storage con `kill -9` vuelve a estar en marcha 1,1 s después (RJ-06,
  `experiments/results/f2/rj05-07-summary/`).

## 3.9 Herramientas de verificación

No forman parte del sistema en marcha, pero producen la evidencia de las secciones 1 y 5.

| Herramienta | Qué hace | Qué comprueba | Dónde |
|---|---|---|---|
| **Inyector de fallos** | Provoca fallos reproducibles sobre los 5 nodos del Compose: `node-kill`, `node-pause`, `proc-kill` (por pidfile), `proc-pause` (`SIGSTOP` y `SIGCONT` por pidfile: un proceso congelado, ni muerto ni respondiendo), `netem` (todo lo que sale del nodo, o con `scope=cluster` solo lo que va al resto del clúster), `partition` (iptables `DROP` en los dos sentidos) y `native-delay` (`Admin.InjectDelay`); objetivos por rol (`leader:s0`); dos fallos a la vez; más de 2 componentes caídos solo con `--beyond-tolerance`. Anota cada paso en `faults.jsonl` y espera a que el clúster vuelva a estar sano. | Que el sistema mantiene sus garantías ante cada clase de fallo y de par (§5.2). | [`experiments/faults_native.py`](../../experiments/faults_native.py) |
| **Checker de historias** | Lee las historias de todos los clientes y empareja cada lectura con la escritura que vio por su `seq`. Las escrituras con resultado desconocido se tratan como "pudo aplicarse". | G1 (escrituras perdidas), G2 (reaplicaciones), G3 (mezclas, con el checker de E3), G4 (dos escrituras en la misma posición), G5–G7 (lecturas atrasadas, resurrecciones y versiones que nadie escribió). | [`experiments/history_checker.py`](../../experiments/history_checker.py) |
| **Harness** | Ejecuta un escenario completo: dataset, carga con el SDK sobre los 5 gateways, fallos a mitad, lectura `strong` final de cada id escrito, checker, y `report.md` con el failover por shard (una sonda de escritura por shard; opcionalmente, otra de lecturas en los tres niveles durante el fallo), el tiempo hasta que los nodos recuperados están listos y las elecciones de los logs. | La liveness medida (§1.6) y la safety de cada ejecución. | [`experiments/runner_native.py`](../../experiments/runner_native.py), [`experiments/campaign_f2.sh`](../../experiments/campaign_f2.sh) |

Supuesto del checker: compara los tiempos de clientes distintos, así que todos tienen que correr
en la misma máquina (un único reloj monotónico). Las tres tienen pruebas propias:
`tests/unit/test_faults_native.py`, `tests/unit/test_history_checker.py` y
`tests/unit/test_runner_native.py`.


---

# 4. Operación de extremo a extremo

Se sigue una petición propia del proyecto desde el cliente hasta el resultado, con los
**mensajes**, las **decisiones** y los **cambios de estado** de cada paso. Son dos operaciones
encadenadas que ejercitan lo distintivo del sistema:
1. un `upsert` de un vector, que devuelve el token `{shard, seq}`;
2. una búsqueda `read_your_writes` con ese token y un filtro de metadatos.

La traza de §4.3 es **real**: el Compose de 5 nodos con el nodo Raft real, `DVS_LOG_LEVEL=DEBUG`
y volúmenes nuevos (`experiments/rj08_trace.sh`; evidencia en
`experiments/results/f2/f2-rj08-trace/`). En esa ejecución el líder del shard 3 era `n4` y el
cliente habló con el gateway de `n1`.

**Punto de partida.** El cliente es el SDK de referencia. Normalmente lleva la lista de los 5
gateways (D15); en la traza se le dio solo el de `n1`, para que todo pase por el mismo. El
gateway de `n1` conoce el líder de cada shard por su sondeo de `Status` (cada 0,5 s desde la
calibración de RJ-04; cada segundo cuando se tomó esta traza) y por las pistas `not_leader` (D11). Los 5 procesos de almacenamiento tienen una réplica de cada uno de los
8 shards (A1); la del shard 3 en `n4` es la líder del término 1.

## 4.1 Escritura: `upsert` de `trace-0`

| Paso | Dónde | Mensaje (de → a) | Decisión | Cambio de estado | Log |
|---|---|---|---|---|---|
| 1 | Cliente (SDK) | genera `request_id` (UUID); `PUT /v1/collections/demo/vectors/trace-0` → gateway `n1` | A qué gateway: el siguiente de la lista, por turno, que no esté en sospecha (`FailoverPolicy`, J-12) | Ninguno | Historia del SDK (al responder) |
| 2 | Gateway `n1`, API (`api/app.py`) | — | Forma del cuerpo (400) → API key (401) → colección (404) → permiso de escritura (403) → tasa (429) → valores: dimensión 128, floats finitos, metadatos dentro de límites (400) → admisión (429), en el orden del contrato §2 | Ocupa un hueco del semáforo de escrituras | — |
| 3 | Gateway, coordinador (`coordinator/writes.py`) | — | `shard = blake2b("demo", "trace-0") mod 8 = 3` (D01); líder conocido de `s3`: `n4` | — | — |
| 4 | Gateway → storage `n4` | gRPC `ShardNode.Write{shard 3, ops [WriteOp upsert], timeout_ms 2000}` (A3; vector en bytes `<f4`) | Plazo de la llamada = plazo de escritura, 2 s | — | — |
| 5 | Réplica `s3/n4`, hilo del *driver* (`replica._accept_writes`) | — | ¿Es líder y está lista? Sí. ¿Op de este shard y colección conocida? Sí. ¿`(demo, trace-0, request_id)` ya aplicada o en vuelo? No (D07). ¿Menos de `max_uncommitted` sin comprometer? Sí | `raft.propose`: entrada nueva en el log en memoria, **índice 13, término 1**; la petición queda en la tabla "en vuelo" | — |
| 6 | Réplica `s3/n4`, hilo de disco (`replica._persist`) | — | El `Ready` del núcleo trae la entrada y los `AppendEntries` que dependen de ella: primero se persiste, luego se envía (`replica._persist`; tests `test_replication.py::test_leader_counts_its_own_copy_only_after_persisting_it` y `test_replica_writes.py::test_vote_reply_is_sent_only_after_the_vote_is_persisted`) | `FileLogStore.append` + `fsync` de la entrada 13 en `/data/s3/raft.log` | — |
| 7 | `n4` → `n1, n2, n3, n5` | gRPC `Raft.AppendEntries{term 1, prev 12/1, entries [13], leader_commit 12}` | — | — | — |
| 8 | Cada seguidor `s3/nX` | `AppendReply{success, match_index 13}` → `n4`, **después** de su `fsync` | Término ≥ el suyo y `prev_log_index/term` coincide (Log Matching): acepta | Entrada 13 en su log y en su disco; su `commitIndex` sigue en 12 | — |
| 9 | Réplica `s3/n4` | — | `matchIndex` de la mayoría ≥ 13 (3 de 5 contando su propia copia, ya persistida) y la entrada es del término actual (Figura 8) | `commitIndex = 13` | — |
| 10 | Réplica `s3/n4`, hilo de máquina de estados (`replica._apply`) | — | Aplicar en orden estricto, una a una (D12) | `ShardCore`: vector + metadatos de `trace-0` con versión 13, entrada de dedup `request_id → resultado`, `applied_seq = 13` | `write.committed` (`seq 13`, `term 1`, `request_id`) |
| 11 | `n4` → gateway → cliente | `WriteReply{ok, outcomes [WriteResult{ok, shard 3, seq 13, created}]}` → HTTP 200 `{"id": "trace-0", "token": {"shard": 3, "seq": 13}, "created": true}` | — | Libera el hueco de admisión | `write.done` en el gateway |
| 12 | Seguidores, en el siguiente latido (≤ 100 ms) | `AppendEntries{leader_commit 13}` | — | Cada seguidor compromete y aplica la 13: `applied_seq = 13` | — |

**Lo que ve el cliente:** un 200 con el token `{shard 3, seq 13}` a los 8,5 ms. Ese token significa
que la escritura es la posición 13 de la historia del shard 3 y que está en el disco de al menos 3
de las 5 réplicas. Si la respuesta se hubiera perdido, el SDK reintentaría con el mismo
`request_id` (en otro gateway si este no contesta) y la réplica devolvería el resultado guardado
sin reaplicarla (G2). Si el líder hubiera caído entre los pasos 5 y 9, el cliente vería 503 o 504
(resultado desconocido) y reintentaría igual.

## 4.2 Búsqueda `read_your_writes` con filtro

| Paso | Dónde | Mensaje | Decisión | Cambio de estado | Log |
|---|---|---|---|---|---|
| 1 | Cliente (SDK) | `POST /v1/collections/demo/search{vector, k 5, filter {lang: es, price ≤ 100}, consistency read_your_writes, tokens}` → gateway `n1` | Tokens: el de `trace-0` más los que el SDK guarda de su sesión (el mayor `seq` por shard de sus escrituras anteriores), así que **cada** shard lleva su `min_seq` | — | — |
| 2 | Gateway, API | — | Las mismas comprobaciones que en 4.1 (permiso de lectura). Filtro parseado y validado (≤ 16 cláusulas). Asigna `query_id = q-56769c287147` y plazo 300 ms | Hueco del semáforo de búsquedas | — |
| 3 | Gateway, coordinador (`coordinator/scatter_gather.py`) | 8 llamadas gRPC `ShardNode.Search{query_id, shard, min_seq, filter_json, consistency}` **en paralelo**, una por shard (D02) | Réplica de cada shard: la siguiente del turno rotatorio del shard que no esté en sospecha. Intento de 120 ms antes de un *hedge* (D09) | — | — |
| 4 | Cada réplica | — | ¿Lista? ¿`applied_seq ≥ min_seq`? Si no, `stale` **sin esperar** (D08: esperar en el hilo de la réplica bloquearía justo la aplicación que espera) | — | `read.served` (DEBUG) con `min_seq`, `applied_seq` y `status` |
| 5 | Réplica `s3/n1` | `SearchReply{stale, applied_seq 12}` | 12 < 13: la escritura de `trace-0` no ha llegado a esta réplica (el latido que le trae el `commitIndex` 13 aún no ha llegado, paso 12 de 4.1) | — | `read.served status=stale` |
| 6 | Gateway | `ShardNode.Search` al líder `s3/n4` | `stale` → redirigir al líder del shard, dentro del mismo plazo | — | `search.stale_redirect` (`replica s3/n1`, `applied_seq 12`, `primary s3/n4`) |
| 7 | Réplicas que responden `ok` | `SearchReply{ok, applied_seq, hits}` | Pre-filtrado dentro del shard (D03) y top-k local exacto con distancias deterministas (D04), en el hilo de máquina de estados: ve un estado completo, nunca un vector con metadatos de otra versión (D12, G3) | — | `read.served status=ok`, `hits` |
| 8 | Gateway | — | Fusión de los 8 top-k por `(distancia, id)` (D02); cobertura 8/8 | — | `search.done` (`redirects 1`, por shard réplica/estado/`applied_seq`) |
| 9 | Gateway → cliente | HTTP 200 `{query_id, results, partial false, coverage 1.0, missing_shards [], shards {...}}` | — | Libera el hueco de admisión | — |

**Lo que ve el cliente:** a los 11 ms, `trace-0` en primer lugar (distancia 0, es su propio
vector), los 4 siguientes que cumplen el filtro, `partial = false` y, en `shards`, que el shard 3
lo respondió `s3/n4` con `applied_seq = 13`. Eso es G6: cada shard con token respondió desde un
estado que lo incluye. Si ninguna réplica del shard 3 hubiera alcanzado el token antes del plazo,
el shard 3 aparecería en `missing_shards` con motivo `stale` y `partial = true`: nunca un
resultado incompleto sin marcar.

## 4.3 Traza real

Todas las líneas de los logs JSON de la ejecución con el `request_id` de la escritura o el
`query_id` de la búsqueda, ordenadas por `mono` (los contenedores comparten el reloj monotónico
del anfitrión). Δt en ms desde la primera línea. Fichero completo:
`experiments/results/f2/f2-rj08-trace/trace.jsonl`.

| Δt (ms) | Proceso | Evento | Campos relevantes |
|---:|---|---|---|
| 0,0 | storage-n4 | `write.committed` | `s3/n4`, leader, term 1, **seq 13**, applied 13, `request_id d87a…` |
| 0,6 | gateway-n1 | `write.done` | upsert, ok, `request_id d87a…` |
| 7,9 | storage-n1 | `read.served` | `s0/n1`, min_seq 6, applied 6, ok, 3 hits, filtrada |
| 8,2 | storage-n1 | `read.served` | `s1/n1`, min_seq 7, applied 7, ok, 3 hits |
| 8,5 | storage-n1 | `read.served` | `s2/n1`, min_seq 5, applied 5, ok, 2 hits |
| 8,8 | storage-n1 | `read.served` | `s3/n1`, follower, **min_seq 13, applied 12, stale** (0,006 ms: no calcula nada) |
| 9,1 | gateway-n1 | `search.stale_redirect` | shard 3, réplica `s3/n1`, applied 12 → `s3/n4` |
| 9,6 | storage-n1 | `read.served` | `s4/n1`, min_seq 5, applied 5, ok, 2 hits |
| 10,2 | storage-n1 | `read.served` | `s5/n1`, min_seq 6, applied 6, ok, 1 hit |
| 10,7 | storage-n4 | `read.served` | `s3/n4`, leader, **min_seq 13, applied 13, ok**, 3 hits |
| 11,1 | storage-n1 | `read.served` | `s6/n1`, min_seq 4, applied 4, ok, 1 hit |
| 11,5 | storage-n1 | `read.served` | `s7/n1`, min_seq 3, applied 3, ok, 0 hits |
| 11,9 | gateway-n1 | `search.done` | read_your_writes, partial false, coverage 1, hedges 0, **redirects 1**, `shards {3: [s3/n4, ok, 13], …}` |

**Cómo se lee.**
- La escritura y la búsqueda se enlazan por el **token**: la escritura quedó en `seq 13` del
  shard 3 (`write.committed`) y la búsqueda exige `min_seq 13` en ese shard. El orden lo dan el
  término y el índice del shard, no las horas: `mono` solo sirve para leer la tabla.
- La línea a 8,8 ms es la decisión central de `read_your_writes`: la réplica seguidora iba un
  paso por detrás (12 < 13), porque el latido con el `commitIndex` 13 aún no le había llegado
  (paso 12 de 4.1), y respondió `stale` al instante. El gateway la redirigió al líder, que sí lo
  tenía. Sin el token, una búsqueda `eventual` habría podido no ver `trace-0` (G5).
- Los otros 7 shards se sirvieron desde las réplicas de `n1` (el turno rotatorio empieza por la
  primera réplica de cada shard), que ya cumplían su `min_seq`.
- El paso de replicación (4.1, pasos 6 a 9 y 12) no deja una línea por entrada: el log de Raft no
  registra cada `AppendEntries` normal, solo las transiciones (elecciones, renuncias, truncados;
  A8). Su evidencia es la posición `seq 13` comprometida y, en las pruebas, el checker de
  invariantes de Raft (`tests/unit/native/raft/invariants.py`).
- No aparece ningún vector ni el contenido del filtro (los logs nunca llevan vectores ni credenciales, §1.5); solo que la búsqueda iba
  filtrada.

**Reproducir:** `sg docker -c experiments/rj08_trace.sh` (~1 min). Hace 5 parejas
upsert + búsqueda y elige la primera cuya búsqueda se redirigió; las demás quedan en
`responses.json`.


---

# 5. Dos fallos y recuperación

Esta sección justifica por qué el diseño cubre **cualquier par** de componentes caídos, agrupando
los pares que se comportan igual (§5.1–5.2), sigue la petición de la sección 4 durante el fallo de
un par representativo y su recuperación (§5.3), dice cómo se comprueba (§5.4) y qué pasa más allá
de dos fallos (§5.5). El fallo de un nodo es el de **todos** los procesos que aloja.

## 5.1 Argumento general

**Qué componentes pueden fallar.** Hay 5 nodos y cada uno aloja dos procesos (A1, D19):
- un **proceso de almacenamiento**, con una réplica de cada uno de los S = 8 shards (§3.3);
- un **gateway** sin estado, que solo guarda en caché quién lidera cada shard (§3.2).

Son 10 procesos en 5 nodos, y el fallo de un nodo es el de sus dos procesos. Cada contenedor
tiene además un supervisor (`deploy/native/supervisor.py`) que lanza los dos y relanza el que
muere; si muere el propio supervisor, el contenedor se para, que es el fallo de ese nodo: no es un
punto único de fallo nuevo. Fuera del runtime
quedan el cliente y la configuración, que es un fichero estático idéntico en cada nodo (D11):
no hay ningún servicio de configuración, coordinador, registro ni broker que pueda caer.

**Por qué cualquier par está cubierto.** Cualquier combinación de dos fallos (dos procesos, dos
nodos, o un proceso y un nodo distinto) elimina como mucho:
- **2 procesos de almacenamiento.** Como cada nodo aloja una réplica de **cada** shard, cada
  grupo Raft pierde como mucho 2 de sus 5 miembros y conserva 3, que son mayoría
  (⌊5/2⌋ + 1 = 3). Con mayoría, el grupo sigue confirmando escrituras y, si el caído era su
  líder, elige otro (§3.4). Nada confirmado se pierde: cada escritura confirmada está persistida
  en 3 réplicas y, con 2 caídas, al menos una de ellas sobrevive y entra en cualquier mayoría
  futura (propiedad *Leader Completeness* de Raft, comprobada por `tests/unit/native/raft/invariants.py`).
- **2 gateways.** Quedan 3, todos equivalentes porque no tienen estado propio: el cliente de
  referencia cambia a otro con el mismo `request_id` (D15), y la deduplicación hace el
  reintento seguro (D07).

Por eso no existe ningún componente cuyo fallo junto con otro cualquiera deje al sistema sin
mayoría en algún shard o sin punto de entrada. El requisito fija el número 5: con 3 réplicas
por shard (la guía de las conferencias), dos caídas dejarían 1 de 3 y el shard dejaría de
aceptar escrituras (D05, §6).

**Qué se recupera solo.** Un proceso o un nodo que vuelve carga su log del disco, se pone al día
con los `AppendEntries` normales del líder (el log no se compacta, así que no hace falta
transferir snapshots) y no sirve lecturas hasta estar **listo** (§3.5). Medido: 2,5 s con
132 000 entradas (R-16).

**Supuestos del argumento** (§1.5): fallos de parada con recuperación y disco estable (un disco
perdido o corrupto deja esa réplica caída y cuenta como fallo); red no bizantina; los
contenedores de una misma máquina simulan dominios de fallo. Una partición que aísla a 2 nodos
equivale, para la mayoría, a dos nodos caídos, y la minoría no confirma nada (§3.4).

## 5.2 Clases de pares

La tabla agrupa los pares por lo que de verdad cambia el comportamiento: cuántas réplicas pierde
cada shard, si entre ellas está su líder, y cuántos gateways quedan. En las columnas, "líder"
significa líder de **algún** shard: con S = 8 shards repartidos, casi cualquier nodo lidera
alguno.

| Clase | Ejemplos | Efecto inmediato | Qué lo cubre | Ventana de indisponibilidad | Qué observa el cliente |
|---|---|---|---|---|---|
| **A. 2 gateways** | `kill -9` de los gateways de n1 y n4 | Peticiones en curso contra esos gateways cortadas o sin respuesta | Los otros 3 gateways; failover del cliente con el mismo `request_id` (D15); dedup (D07) | Lo que tarde el cliente en detectar el fallo: inmediato si la conexión se rechaza, el plazo de la petición si cuelga | Un reintento transparente. Una escritura cortada tras enviarse tiene resultado **desconocido** hasta el reintento, que devuelve el mismo token |
| **B. Gateway + proceso de almacenamiento** (de nodos distintos) | gateway de n2 + storage de n5 | La clase A con un gateway, más la clase C o D con una réplica por shard | Lo de A y lo de C/D, que son independientes | El máximo de las dos | Lo de A y lo de C/D |
| **C. 2 procesos de almacenamiento, ningún líder entre ellos** | storage de n3 y n4 cuando no lideran nada | Cada shard pierde 2 seguidores; quedan 3 réplicas con su líder | Mayoría intacta; el gateway prueba otra réplica en las lecturas (*hedge* tras 120 ms, sospecha local de 2 s, D09) | Ninguna para escrituras. En lecturas, solo latencia: el intento que cae en una réplica muerta falla rápido o vence a los 120 ms y se repite en otra | Búsquedas con cobertura completa, alguna más lenta; escrituras normales |
| **D. 2 procesos de almacenamiento, alguno líder** (el caso habitual) | storage de n1 (líder de s0, s5) + storage de n2 | Los shards que lideraban se quedan sin líder; los demás, como en C | Elección Raft en cada shard afectado, en paralelo e independiente, entre sus 3 réplicas vivas (§3.4); el gateway aprende el líder nuevo por las pistas `not_leader` y el sondeo de `Status` | Escrituras de esos shards: 503 reintentable hasta el líder nuevo (C1). Medido en local: **1,1–1,5 s** tras un `kill -9` (R-15); techo declarado `T_FAILOVER` ≤ 10 s. Búsquedas `eventual`/RYW: como en C | Algunas escrituras con 503 que el cliente reintenta con el mismo `request_id` (una que ya estaba en el líder cuando murió puede haberse aplicado: resultado desconocido, contrato v1.2; el reintento devuelve el mismo token); 504 solo si el líder sigue vivo pero no consigue la mayoría a tiempo (partición, pausa); ninguna escritura confirmada perdida; lecturas `strong` de esos shards como parciales marcados durante la ventana (`unreachable` si iban al líder caído, `unserved` si una réplica responde que no hay líder) |
| **E. 2 nodos completos** | `docker kill` de n1 y n2 | D (2 procesos de almacenamiento) + A (2 gateways) a la vez | Lo de A y lo de D | El máximo de las dos | Lo de A y lo de D |
| **F. Proceso + nodo distinto** | storage de n3 + nodo n5; o gateway de n3 + nodo n5 | Storage + nodo: 2 réplicas por shard y 1 gateway (D + A). Gateway + nodo: 1 réplica por shard y 2 gateways (C/D + A) | Lo de sus componentes | El máximo de sus componentes | Lo de sus componentes |
| **P. Partición 2\|3** (extensión: campaña F5/F7) | n1, n2 \| n3, n4, n5 | Para la mayoría, como E. La minoría sigue viva pero aislada | Solo la mayoría confirma; el líder aislado renuncia solo (`check_quorum`); al reparar, sus entradas sin confirmar se truncan y el pre-voto evita elecciones innecesarias | Como D en los shards cuyo líder quedó en la minoría | Escrituras como en D. Un cliente conectado a un gateway de la minoría lee `eventual` atrasado con su posición (C4-2) y no puede escribir; con el failover del cliente pasa a la mayoría |
| **Pausa de 2 nodos** (fallo gris; extensión: campaña F3) | `docker pause` de n1 y n4 | Para Raft, como E: los seguidores dejan de oír al líder congelado. Pero lo congelado no rechaza las conexiones: lo que se le envía espera | Elección Raft como en D; el líder congelado no confirma nada mientras duerme y, al despertar, ve un término mayor y se baja sin provocar elecciones | Mayor que en E: el cliente solo descarta un gateway o un líder congelado cuando vence su plazo (la sonda, 2,5 s; el gateway espera al líder hasta 2,5 s y responde 504) | Escrituras a ese líder: 504 (resultado desconocido) en vez de 503, y el reintento con el mismo `request_id` es seguro; una petición a un gateway congelado espera el plazo del cliente. Ninguna escritura confirmada perdida |

**Por qué cada agrupación es válida:**
- **Todos los nodos son iguales** (A1): cada uno aloja una réplica de cada shard y un gateway, y la
  colocación no depende de la identidad del nodo. Por eso basta con contar qué pierde cada
  shard, sin mirar qué nodos concretos caen.
- **Los shards son independientes**: cada grupo Raft decide solo sobre su shard. Un par de fallos
  le quita a **cualquier** grupo como mucho 2 réplicas, y lo único que cambia su comportamiento es
  si su líder estaba entre ellas (clase D) o no (clase C). Varios shards afectados a la vez se
  recuperan en paralelo, sin coordinarse.
- **Los gateways son intercambiables**: no tienen estado autoritativo (solo una caché de líderes que
  se reconstruye con el sondeo), así que perder 1 o 2 solo cambia cuántos quedan (al menos 3).
- **Un nodo es la suma de sus dos procesos**, y los efectos de la capa de almacenamiento y la de
  gateways no interactúan: una escritura necesita **un** gateway vivo **y** mayoría en su shard,
  y los dos se cumplen en todas las clases. Por eso B, E y F son combinaciones de A, C y D, y su
  ventana es el máximo de las de sus componentes.
- **El peor caso de reparto no cambia la clase.** Raft no reparte los liderazgos: un nodo puede
  liderar casi todos los shards (se ha visto liderar 5–7 de los 8). Si cae, todos esos shards
  pierden el líder a la vez y eligen otro en paralelo, cada uno en su grupo: la ventana es la del
  más lento, aunque afecte a casi todas las escrituras durante ese tiempo (con 6 shards sin líder
  a la vez, en `f2-rj14-two-nodes` y `f2-rj07-partition-a`, todos volvieron a aceptar escrituras
  en 1,3 s y 1,9 s).
- **Lo que distingue a D de C es solo el tiempo**: la ventana de elección. La seguridad (ninguna
  escritura confirmada perdida, sin dos líderes por término) es la misma en todas las clases
  porque no depende de cuál caiga, sino de que siempre quedan 3 de 5.

**Evidencia por clase.** Cada clase se ejecutó en el despliegue real (Compose de 5 nodos con el
nodo Raft), con carga de 8 clientes del SDK repartidos entre los 5 gateways, una sonda de
escritura por shard y el checker de historias al final (RJ-05 a RJ-07, con los tiempos
calibrados en RJ-04 y el código final de la fase; detalle y registro experimental en
`experiments/results/f2/rj05-07-summary/`, y la pausa en `experiments/results/f2/review-final/`).
En todas: **0 violaciones del checker, 0 escrituras confirmadas perdidas y todas las búsquedas de
la ventana del fallo con cobertura completa**, salvo 7 parciales marcados (0,35 % de las búsquedas)
en el primer medio segundo de cada partición; y una elección por cada shard que perdió su líder, con
una sola excepción (el voto dividido, más abajo). Esos 7 tienen cobertura 0 y llegan por cualquiera de los 5 gateways: el turno de réplicas
avanza a la vez en todos los shards (`src/dvs/coordinator/routing.py`, `read_order`), así que en
una búsqueda todos empiezan por el mismo nodo y el *hedge* va al siguiente; si esos dos son
justo los de la minoría y el gateway aún no sabe que no responden, los 8 shards agotan el plazo.
En cuanto el gateway sospecha de esas réplicas, deja de pasar (salieron 7 y 7 también en las tandas
anteriores). Repartir el turno entre shards no los quitaría: perdería las mismas lecturas, repartidas en
más búsquedas a las que les falta un shard o dos. Los quitaría un segundo *hedge*, que se valora en la
Fase 3 ([`../PLAN_FASE3.md`](../PLAN_FASE3.md), J3-08). La tanda que se cita se hizo con la
máquina anfitriona en calma; en una anterior, su firmware la congeló durante segundos y hubo que
repetir ocho ejecuciones (README del resumen).

| Clase | Par ejecutado | Shards que perdieron su líder | Escrituras de esos shards de nuevo aceptadas tras | Resto de shards |
|---|---|---|---|---|
| A | gateways de n2 y n4 | 0 | — | 0,16 s |
| B | storage del líder de s1 + gateway de otro nodo | 2 | 1,1 s | 0,14 s |
| C | storage de dos nodos que no lideraban nada | 0 | — | 0,14 s |
| D | storage del líder y de un seguidor de s0 | 4 | 1,4 s | 0,23 s |
| E | nodos n1 y n2; nodos del líder y de un seguidor de s0 | 5 y 5 | 2,7 s (voto dividido) y 1,4 s | ≤ 0,33 s |
| F | gateway de n1 + nodo n3; storage del líder de s1 + otro nodo | 2 y 3 | 1,7 y 1,5 s | ≤ 0,24 s |
| P | particiones 2\|3 de 15 s (dos) | 6 y 4 (aislados) | 1,9 y 1,9 s | — |
| Pausa | `docker pause` de los nodos del líder y de un seguidor de s0, 10 s | 6 | 7,8 s (líder nuevo a 0,9–1,2 s) | 2,6 s |

Los tiempos son los que ve un cliente: incluyen la elección (≈ 1 s) y lo que tarda el gateway en
aprender el líder nuevo (por la pista `not_leader` si el líder viejo sigue vivo; si no, por el
sondeo de `Status`, cada 0,5 s). Antes de la calibración (RJ-04) la clase E tardaba 3,5–3,7 s:
el gateway usaba además una copia del mapa de shards con caducidad de 2 s y seguía escribiendo al
líder muerto. Todos quedan muy por debajo del techo declarado (`T_FAILOVER` ≤ 10 s). En la partición,
además: la minoría no confirma nada, sus réplicas no inician elecciones (solo pre-votos), una
lectura `strong` por un gateway de la minoría da 503 (nunca datos atrasados), las `eventual` y
las búsquedas se siguen sirviendo, y al reparar las entradas sin confirmar se truncan en menos de
1 s sin ninguna elección.

**El voto dividido.** Los 2,7 s de la clase E son de un solo shard, s2. Con dos nodos caídos quedan 3 de 5,
así que ganar exige los tres votos. Dos de los supervivientes se presentaron en el mismo término con
milisegundos de diferencia, cada uno se votó a sí mismo y ninguno llegó a tres; ganó uno en la ronda
siguiente, un plazo de elección después. Es el caso que los plazos aleatorios hacen raro, no imposible:
pasó en 1 de los 66 shards que perdieron su líder en esta tanda. La seguridad no cambia, y los otros 4
shards sin líder de esa ejecución volvieron a escribir en 1,5 s o menos.

**La pausa** es la única fila donde la ventana crece, y no por Raft: las elecciones van igual de
rápido que con un `docker kill`. Lo que tarda es el cliente en descartar lo congelado: la sonda
espera 2,5 s cada vez que le toca un gateway congelado (por eso también el resto de shards ve 2,6
s), y el gateway espera hasta 2,5 s al líder congelado antes de responder 504 (hubo 4). Según cuántas
de esas esperas toquen seguidas, la primera escritura confirmada por el líder nuevo llega a 2,6 o a 5,1 s;
los 7,8 s de la tabla son de la primera que **empezó** después del fallo. Al despertar, los seis
líderes viejos se bajan por término mayor en ~0,1 s como mucho, sin ninguna elección después; checker
limpio.

**Recuperación.** Un nodo que vuelve tras 10 s caído tiene sus 8 réplicas listas 1,6–2,1 s después
de recuperarlo, en las cinco ejecuciones de la clase E (las dos de la tabla y tres más de la
revisión, `experiments/results/f2/review-final/`): cada líder vuelve a hablarle 0,7–1,1 s después
de que arranque su storage. Con 100 000 vectores (RJ-06), un nodo que estuvo caído 30 s lee su log
en 0,35 s y tiene sus 8 réplicas listas y al día en 2,4 s.

## 5.3 Par representativo: caen a la vez el nodo con el líder del shard s y otro nodo

Es la clase E de §5.2 con el peor reparto para la petición de la sección 4. El nodo que muere es
el que lidera el shard de `trace-0`, así que esa petición pierde a la vez su líder, una réplica más
y dos gateways. Se siguió **la misma petición de la sección 4** durante el fallo y la recuperación:
la misma colección, el mismo filtro `{lang: es, price ≤ 100}` y la misma pareja de operaciones,
sobre ids del shard s = 3:
- un `upsert`, que devuelve un token;
- en seguida, una búsqueda `read_your_writes` con ese token. Si el `upsert` falla, la búsqueda va
  con el último token confirmado: así se ve qué lee un cliente mientras no puede escribir.

Cada pareja empieza 0,25 s después de la anterior, con el SDK de referencia y los 5 gateways.

A la vez, una **sonda** escribe en el shard 3 cada 0,1 s, sin reintentos y por un gateway que no
cae. La sonda mide cuándo vuelve a aceptar escrituras el sistema, independientemente de cómo
cambie de gateway el cliente.

La ejecución es real: el Compose de 5 nodos con el nodo Raft y volúmenes nuevos, en Docker
Desktop (`experiments/rj09_pair_trace.sh`; evidencia en `experiments/results/f2/f2-rj09-pair/`).
`docker kill` de `n1` (líder de `s3`, término 1) y de `n5`; 15 s después, `docker start` de los dos.

Todos los instantes están en **un solo reloj**, el de los contenedores, y se cuentan desde la
primera muerte:
- **Muertes y arranques:** eventos `kill` (SIGKILL) y `start` del demonio de Docker, escuchados
  en directo.
- **Logs:** los JSON de los procesos.
- **Cliente:** corre en el anfitrión, y sus instantes se pasan al reloj de los contenedores con un
  desfase medido por el algoritmo de Cristian. Incertidumbre: ±0,16 s.

| Instante | Evento | Estado del sistema | Lo que ve el cliente |
|---|---|---|---|
| −0,15 s | Carga normal: la pareja de la sección 4 | `s3`: líder `n1`, término 1; 5 réplicas listas | `upsert` → 200 con token; búsqueda con `partial = false` y su propio vector primero |
| **0** (+8 ms) | SIGKILL de `n1` y de `n5` | Mueren sus dos procesos: 2 réplicas de cada shard (entre ellas el líder de `s3`) y 2 gateways. Los otros 3 seguidores de `s3` dejan de recibir latidos | — |
| 0,05 s | Primera escritura que falla | `s3` sin líder; los gateways vivos todavía apuntan a `n1` | El SDK prueba gateways: los de `n5` y `n1` cortan la conexión (`connection_lost`), el de `n2` responde **503** (no hay líder: reintentable). Agotados los reintentos, 503. Su búsqueda, con el último token, **responde completa** (cobertura 8/8): las lecturas no dependen del líder |
| 1,24 s | Pre-voto en `s3` | Un seguidor no oye al líder desde hace más que su plazo de elección (1-2 s, aleatorio). Pregunta antes si ganaría, sin subir el término (D05) | Las escrituras a `s3` siguen con 503; las búsquedas, completas |
| 1,26 s | Elección | Gana el pre-voto (los 3 nodos vivos, mayoría de 5, le dan la razón) y pasa a candidato en el término 2 | — |
| **1,31 s** | **`n2` líder de `s3`, término 2** | Tiene la mayoría (3 de 5) con su log al día. Ninguna escritura confirmada se pierde: estaba en el disco de 3 réplicas y al menos una sigue viva (§5.1) | — |
| 1,36-1,70 s | Los gateways vivos aprenden el líder nuevo | Por el sondeo de `Status`, cada 0,5 s (RJ-04); `n4` a 1,36 s, `n2` a 1,66 s, `n3` a 1,70 s | — |
| 1,73 s | Primera escritura comprometida en `s3` | `write.committed` de `n2`, término 2, posición 152 | — |
| **1,78 s** | La sonda vuelve a escribir | **Hueco de escrituras de 1,79 s** (17 respuestas 503, reintentables) | Un cliente pegado a un gateway vivo vuelve a escribir aquí |
| 5,46 s | El cliente con los 5 gateways vuelve a escribir | — | En esta ejecución, 3,7 s después que la sonda: el SDK volvió a probar los gateways muertos al acabar su enfriamiento, y en Windows cada conexión a un puerto cerrado tarda ~2 s en rechazarse (en Linux, al instante). Es un efecto del anfitrión, no del sistema |
| 16,7-17,5 s | `docker start` de `n1` y `n5` | El supervisor arranca storage y gateway de cada nodo | — |
| 18,4-19,5 s | Los procesos storage leen su log del disco | `n5`: 185 entradas en 50 ms; `n1`: 186 en 68 ms. Vuelven como **seguidores** del término 2: no votan por nadie con un log más corto, ni sirven lecturas antes de estar listos | — |
| **20,15 s** | Todas sus réplicas, listas | Se ponen al día con los `AppendEntries` normales del líder (el log no se compacta: no hay snapshots que transferir). RF efectivo = 5 otra vez | Nada visible: los 5 gateways vuelven a estar disponibles para el SDK |

**Resultado del checker** (las historias del SDK, de la sonda y de las lecturas `strong` finales):
- **0 violaciones**;
- 636 escrituras confirmadas y 20 de resultado desconocido (el SDK anota así, por prudencia, un
  503 o un corte después de enviar: el checker acepta que se aplicaran o no, nunca dos veces);
- 616 lecturas finales.

Ninguna escritura confirmada se perdió y ninguna se aplicó dos veces. Ninguna búsqueda devolvió
un resultado incompleto sin marcarlo.

**Qué sostiene cada fila:**
- la disponibilidad de las lecturas, que no esperan al líder (`eventual`/RYW a cualquier réplica
  lista, D08);
- Raft con pre-voto (D05);
- la persistencia antes de responder (D10);
- el sondeo de líderes en el gateway (D11);
- el reintento idempotente del SDK (D07, D15).

En Linux, la clase E con 8 clientes (RJ-05, §5.2) dio un failover visto por el cliente de
1,1–1,8 s en cuatro ejecuciones y de 2,7 s en la quinta, la del voto dividido. Es coherente con los
1,79 s de la sonda.

**Repetido en Linux** (el mismo guion, con el código final; evidencia en
`experiments/results/f2/f2-rj09-pair-linux/`): `docker kill` de `n5` (líder de `s3`) y de `n4`;
pre-voto a 1,01 s, líder nuevo (`n3`, término 2) a 1,02 s, hueco de escrituras de la sonda de
1,20 s, y el cliente con los 5 gateways vuelve a escribir a 1,34 s (un hueco de 1,46 s desde su
última escritura antes del fallo): los 5,46 s de la ejecución en Windows eran el rechazo lento de
las conexiones a los gateways muertos, no el sistema. Las réplicas de los nodos reiniciados están
todas listas 1,4–1,5 s después de su `docker start`. Checker: 0 violaciones (532 escrituras
confirmadas, 507 lecturas finales).

## 5.4 Cómo se comprueba

La propiedad prometida tiene tres partes, y cada una se mide:

| Qué se promete | Cómo se mide | Resultado |
|---|---|---|
| **Seguridad:** nada confirmado se pierde, nada se aplica dos veces, cada lectura ve tanto como pidió o lo declara | Checker de historias (J-15) sobre todas las historias del SDK, con una lectura `strong` final de cada id escrito. Comprueba escrituras perdidas, lecturas `strong` atrasadas, RYW, resurrecciones, versiones fantasma, reaplicaciones y dos escrituras en la misma posición | 0 violaciones en el par representativo, en las 12 ejecuciones de RJ-05 a RJ-07 (todas las clases de §5.2), en la pausa de dos nodos y en las tres de RJ-14, con lecturas de los tres niveles durante el fallo |
| **Escrituras disponibles tras una ventana acotada** (`T_FAILOVER` ≤ 10 s) | Sonda de escritura por un gateway vivo, sin reintentos; y el primer `write.committed` del shard en los logs | 1,79 s en el par representativo (Docker Desktop) y 1,20 s al repetirlo en Linux; 1,1–1,8 s en las clases de §5.2 (Linux), 2,7 s con un voto dividido; 2,6–7,8 s con dos nodos congelados (`docker pause`) |
| **Búsquedas con cobertura completa** durante el fallo | `coverage` y `missing_shards` de cada búsqueda de la ventana | 8/8 en el par representativo y en las clases A–F de §5.2; en las dos particiones, todas salvo 7 parciales marcados en el primer medio segundo del corte (§5.2) |
| **Recuperación automática** | Eventos `storage.started` (entradas leídas del disco), `raft.peer_recovered` y `replica.ready` de los nodos que vuelven | Clase E (cinco ejecuciones): cada líder vuelve a hablar al nodo 0,7–1,1 s después de que arranque su storage y sus réplicas están listas 1,6–2,1 s después de recuperarlo. Par representativo: 0,65 s (`n1`) y 1,38 s (`n5`) tras arrancar su storage en Docker Desktop; 1,4–1,5 s tras el `docker start` en Linux. Con 100 000 vectores, 2,4 s (RJ-06) |

**Qué lecturas juzgó el checker.** «0 violaciones» vale lo que valgan las lecturas que recibió. En RJ-05 a
RJ-07 son casi todas `strong` finales, con el clúster ya recuperado: prueban que nada confirmado se
perdió, no que las lecturas cumplan su nivel **durante** el fallo. Para eso está RJ-14
(`experiments/results/f2/rj14-reads/`): por cada shard, un lector pide el id que otro cliente está
escribiendo, en los tres niveles y sin reintentos, mientras cae el nodo líder, caen dos nodos o la red se
parte 2|3. Con el fallo activo se respondieron 1 024 lecturas `eventual`, 841 `read_your_writes` y 788
`strong`; de ellas, 663, 523 y 472 en shards que habían perdido su líder. **0 violaciones**, y toda versión
leída es la de una escritura confirmada.

La partición enseña la diferencia entre los niveles. Por los gateways de la minoría, pasado el primer
segundo, `eventual` respondió 179 veces, 175 con una versión atrasada (hasta 55 escrituras confirmadas por
detrás). Por los mismos gateways y sobre los mismos ids, `strong` dio 503 las 190 veces, 8 de ellas ante
un líder aislado que aún se creía líder, y `read_your_writes`, en cuanto hubo un token posterior al corte.

Un límite del diseño, visto en un shard de cada una de las tres ejecuciones: una escritura confirmada está en
el log de 3 réplicas, pero los seguidores no la aplican hasta el siguiente mensaje del líder. Si el líder
muere en ese hueco (decenas de ms), un `read_your_writes` con ese token da 503 (`stale`) hasta que hay líder
nuevo, igual que una lectura `strong`: tarda, pero no miente.

Además, `make test-native` repite en local, sin Docker, el `kill -9` de un líder con el checker
(`tests/integration/native/test_crash_recovery.py`) y la partición 2|3.

**Lo que destapó esta medición** (arreglado y vuelto a medir; tests en
`tests/unit/native/leaders/test_leaders.py` y `tests/unit/native/transport/test_grpc_transport.py`):
- **El sondeo de líderes de un gateway podía morir.** Cuando una llamada llega a un nodo
  equivocado (una IP reasignada por Docker, antes de las IP fijas), el transporte rehace el canal. Antes cerraba el viejo
  de golpe, y eso cancelaba las llamadas que aún corrían por él, entre ellas el `Status` del
  sondeo. El sondeo trataba esa cancelación como si fuera la suya y se paraba. A partir de ahí,
  ese gateway solo corregía líderes con las pistas `not_leader`. Lo observado: tras 3 fallos, un
  gateway siguió creyendo líder a un nodo muerto durante 10 s.
  - Arreglo: el canal viejo se cierra en segundo plano, dejando terminar lo que lleva (cada llamada
    tiene su plazo).
  - Arreglo: el sondeo solo se detiene si se cancela su propia tarea.
- **Un nodo que vuelve con otra IP tardaba en ser visto.** gRPC solo vuelve a consultar el DNS cada
  30 s por defecto, así que un canal antiguo seguía intentando la IP vieja: el líder tardó ~9 s en
  ver a dos nodos reiniciados. Arreglo: consultar como mucho cada 1 s. En la repetición, el líder
  recuperó cada enlace menos de 0,6 s después de que el nodo arrancara, aunque hubo un cruce de
  IP.
- **Ese arreglo tenía un efecto secundario** (lo encontró la revisión de la fase). Volver a
  resolver el nombre tras un fallo pregunta al DNS de Docker, que no resuelve un contenedor
  parado: gRPC se quedaba sin dirección y reintentaba la resolución con espera exponencial, y un
  nodo reiniciado tardaba hasta 6,2 s en verse (2 de 3 repeticiones del escenario de la clase E).
  Arreglo: cada nodo tiene una IP fija y los 5 nombres están en `/etc/hosts` de todos los
  contenedores (§2.4), así que el nombre se resuelve sin el DNS de Docker, también con el nodo
  parado, y un nodo reiniciado conserva su dirección (dos nodos ya no pueden intercambiarlas). En
  las cinco ejecuciones de la clase E con el código final, el enlace más lento vuelve a 0,7–1,1 s
  y las réplicas están listas a 1,6–2,1 s, frente a 6,2 s y 7,3 s antes
  (`experiments/results/f2/review-h2-reconnect/`, `experiments/results/f2/review-final/`; test en
  `tests/unit/native/test_native_deploy.py`).

Ninguno de los tres afectaba a la seguridad (el checker dio 0 violaciones también antes); sí a
cuánto tarda el sistema en volver a la normalidad.

**Lo que destapó la revisión previa a la entrega.** Un seguidor que arranca quedaba «listo» al aplicar el
índice confirmado del primer líder que oía. Pero un líder que también acaba de arrancar no sabe qué hay
confirmado hasta que compromete la no-op de su término, y mientras tanto anuncia un 0: el seguidor se daba por
al día con el estado vacío y servía búsquedas `eventual` incompletas sin marcarlas. Pasaba al reiniciar los
5 nodos a la vez, y podía pasar con dos fallos si el líder caído volvía a ganar la elección. Ninguna
medición anterior lo había provocado. Ahora la réplica espera además a haber aplicado una entrada del
término de ese líder (§3.5). Medido con tres reinicios de los 5 nodos bajo búsquedas: de 17 respuestas
incompletas sin marcar y 96 de 120 réplicas listas antes de tiempo, a **0 y 0**
(`experiments/results/f2/restart-all/`). No afectaba a las escrituras confirmadas, a `read_your_writes` ni a
`strong`, que comprueban su posición. Todo lo medido en Linux que cita esta sección es posterior al arreglo;
las trazas en Docker Desktop de §5.3 y §5.5 son anteriores, y por eso llevan al lado su repetición en Linux.

## 5.5 Más allá de lo garantizado: tres nodos a la vez

La garantía es para **dos** fallos. Con tres, cada shard se queda con 2 réplicas de 5, sin mayoría.
El diseño elige entonces la consistencia sobre la disponibilidad para las escrituras, y la
disponibilidad marcada para las lecturas (D05 para las escrituras, D09 para las lecturas). Se ejecutó el mismo experimento de §5.3 con
`--beyond-tolerance`: `docker kill` de `n1` (líder de `s3`), `n5` y `n4`, 15 s caídos
(`experiments/results/f2/f2-rj09-three/`).

| Instante | Lo que pasa |
|---|---|
| 0 | SIGKILL de los tres nodos: 3 réplicas de cada shard y 3 gateways |
| 0,2 s → 19,9 s | **Ninguna escritura se confirma:** ningún shard tiene mayoría, y la sonda (shard 3) recibe 196 respuestas 503. Nunca un éxito falso: sin mayoría no hay compromiso |
| 1,6 s en adelante | Los supervivientes de `s3` hacen pre-votos una y otra vez y **no ganan ninguno**: con 2 de 5 no hay mayoría, así que no suben el término. Sin el pre-voto, cada intento inflaría el término y molestaría al volver los demás (D05) |
| toda la ventana | **Las búsquedas siguen respondiendo** desde las réplicas vivas: 7 de 7 con cobertura 8/8 en esta ejecución, porque los supervivientes ya habían aplicado el último token del cliente. Si una réplica no lo tuviera, el shard aparecería en `missing_shards` como `stale`, con `partial = true`: nunca datos atrasados presentados como completos. Una lectura `strong` no tiene líder al que preguntar: no devuelve datos atrasados (un `get` da 503; una búsqueda marca el shard), como en la minoría de una partición (RJ-07) |
| 16,9-18,5 s | Vuelven los tres nodos; leen su log (193 entradas, 49-93 ms) |
| **19,71 s** | `n3` es líder de `s3` en el término 2 (el siguiente al de antes: los pre-votos no lo inflaron) |
| 19,91-19,99 s | Primera escritura comprometida; la sonda vuelve a escribir |
| 20,71 s | Todas las réplicas, listas |

Checker: **0 violaciones**, con 633 lecturas finales. Repetido en Linux
(`experiments/results/f2/f2-rj09-three-linux/`, caen `n5`, `n4` y `n3`): ninguna escritura
confirmada en 17,4 s (173 respuestas 503 de la sonda), 66 de 66 búsquedas completas mientras las
escrituras fallaban, líder nuevo de `s3` en el término 2 a 17,34 s (1,9 s después del primer
`docker start`) y 0 violaciones (507 lecturas finales).
Más allá de la garantía, el sistema deja de
aceptar escrituras, pero no corrompe nada ni pierde nada que hubiera confirmado. Las búsquedas
siguen sirviéndose y declaran lo que no pueden garantizar. En cuanto vuelve una mayoría, se
recupera solo.


---

# Registro de decisiones

Una tabla compacta que muestra que las abstracciones de Ray se retiraron **deliberadamente**, y
no que se sustituyó Ray por una colección aleatoria de tecnologías. Las 17 decisiones
arquitectónicas que enumera la metodología tienen su fila (§A.1); las que no necesitan un
mecanismo propio lo justifican en §A.2. Detalle de cada decisión en
[`../00_introduccion.md`](../00_introduccion.md) §5 (Dnn) y evidencia en las fichas (§3) y en §5.

## A.1 Tabla de decisiones

Las filas marcadas con ★ son las 17 decisiones de la metodología, en su orden.

| Requisito | Fase 1 (Ray) | Alternativas nativas | Diseño elegido | Razón / compromiso |
|---|---|---|---|---|
| ★ Comunicación | Llamadas a actores (`.remote()`) por el core worker de Ray | REST / gRPC / broker de mensajes | REST/JSON hacia el cliente; gRPC + protobuf entre procesos; sin broker (D14) | Contrato tipado, deadlines nativos y vectores en binario. Un broker sustituiría la replicación que el proyecto debe mostrar |
| ★ Identidad | Nombres de actor del GCS; PID | UUID / nombre estable / dirección | `node_id` estable (config), `incarnation` nueva por arranque, `replica_id = s{shard}/{node}`, `request_id` del cliente, `query_id` del gateway (D06, A1); cada llamada interna nombra su `node_id` destino y el receptor lo comprueba (A3) | Cada identificador tiene su regla de cambio: distingue un proceso reiniciado del viejo y un reintento de una escritura nueva. La dirección no identifica: una IP puede pasar a otro nodo al reiniciar contenedores |
| ★ Descubrimiento / bootstrap | GCS + actores con nombre; el gateway entra por Ray Client | Estático / registro con leases / gossip / DHT | Lista estática de nodos en un fichero idéntico en todos (D11, A2) | Con 5 nodos el lookup es de un salto; no hay un registro que pueda caer. Coste: añadir un nodo exige reconfigurar |
| ★ Membresía | Runtime de Ray (nodos y actores vivos) | Estática / cambio de membresía de Raft / gossip | Estática por configuración; lo único dinámico, quién lidera cada shard, lo decide Raft (D11) | Gossip sería una segunda fuente de verdad. Un nodo perdido para siempre deja su grupo con 4 réplicas hasta que vuelva |
| ★ Propiedad del estado | Actor primario de cada shard, elegido por el `Catalog` y fijo | Primario fijo / primario elegido / sin líder | El grupo Raft de cada shard es autoritativo; su líder del término ordena las escrituras; cada réplica es dueña exclusiva de su copia (D05, D12) | Ninguna réplica sola es autoritativa: lo confirmado es lo que tiene la mayoría |
| ★ Durabilidad | Ninguna (estado en memoria; `max_restarts` reinicia vacío) | Sin persistencia / WAL / WAL + snapshots + `InstallSnapshot` | Log de Raft en disco con `fsync` antes de responder; término y voto persistidos antes que las entradas; el log no se compacta (D10, A5) | "Confirmada" = persistida en 3 de 5. Coste: `fsync` en el camino crítico, amortizado agrupando un `Ready` por `fsync` |
| ★ Replicación | Primario → backups en memoria, W = 2 de 3 | Primario-backup con quórum / Raft por shard / sin líder (R + W > N) / plano de control + primario-backup | Raft por shard, RF = 5, mayoría 3 (D05) | Tolera cualquier par de fallos con un solo protocolo. Coste: 5 copias y un latido por grupo |
| ★ Consistencia | 3 niveles sobre primario/backups | Solo lineal / solo eventual / niveles elegibles | `eventual`, `read_your_writes` y `strong` (ReadIndex) por petición; sin snapshot global entre shards (D08) | Cada nivel dice qué historias puede ver el cliente; solo paga coordinación quien la pide |
| ★ Reintentos y duplicados | Ninguno automático (`max_restarts = 0`); reintentos del SDK | Idempotencia natural / dedup / no reintentar | `request_id` obligatorio y tabla de dedup dentro del estado replicado (D07) | Reintentar es seguro también tras un cambio de líder; una escritura que entra dos veces al log se aplica una vez. Contrato v1.2 (aclaración, sin cambio de API): un 503 en una escritura, como un 504, puede dejar el resultado desconocido si el líder murió con ella dentro; el remedio es el mismo reintento con el mismo `request_id` |
| ★ Detección de fallos | `RayActorError` y reinicio del actor | Heartbeats + leases / timeout de elección / detector externo | Timeout de elección aleatorio en cada grupo (1–2 s) con pre-voto; *check quorum* en el líder; en el gateway, sospecha local por timeouts que solo cambia el enrutamiento (D11, C3) | Un timeout es sospecha, no certeza: nunca borra estado y la seguridad no depende de acertar |
| ★ Partición | No aplicaba | Ambos lados escriben (y reconcilian) / solo la mayoría | Solo el lado con mayoría de cada shard confirma; la minoría sirve `eventual` sin límite de tiempo (C4-2) | Las escrituras priorizan consistencia; las lecturas, disponibilidad con su posición declarada |
| ★ Recuperación | Reinicio del actor **vacío**, marcado "no listo" | Reconstruir de otra réplica / snapshot / log local | Cargar el log local, ponerse al día con el líder por `AppendEntries` y no servir hasta estar "lista" (D10) | Medido: 2,5 s con 132 000 entradas. Un log corrupto deja la réplica caída: arrancar vacía no es seguro |
| ★ Reconciliación | No aplicaba (primario fijo) | Anti-entropía / read-repair / truncado por log | Comprobación de `prev_log_index/term` y truncado de las entradas no confirmadas del líder viejo (D05) | Log Matching lo garantiza; evidencia `raft.truncated` |
| ★ Scheduling / placement | Placement groups `STRICT_SPREAD` y recursos lógicos | Dinámico / estático | Estático: cada nodo aloja una réplica de cada shard (A1) | El problema no necesita mover trabajo; ver §A.2 |
| ★ Backpressure | `max_pending_calls`, `max_concurrency` | Colas sin límite / admisión acotada | Semáforos y límite de tasa en el gateway, cola acotada por réplica, propuestas sin confirmar acotadas, 429 inmediato; una lectura cuyo cliente ya se fue no se calcula (D13) | Fallar rápido evita la amplificación; el trabajo abandonado dejaba sin CPU a los latidos (R-16) |
| ★ Observabilidad | Dashboard y logs de Ray + logs propios | Logs / métricas / trazas / historias | Logs JSON con `node_id`, `incarnation`, `shard`, `term`, `seq`, `request_id`, `query_id`; `Status` por réplica; métricas p50/p95/p99; historias del cliente y su checker (J-15) (D17, A7, A8) | Evidencia legible por máquina que reconstruye el orden sin fiarse de las horas |
| ★ Seguridad | Ninguna (Ray sin token en el Compose) | mTLS / API key / sin control | API key por cliente con permisos por colección, límites de entrada, rate limit; red interna confiable (D16) | Declarado: sin nodos bizantinos ni atacante dentro del host |
| Failover del líder | El shard quedaba sin primario para siempre | Reinicio / elección / reroute | Elección Raft + reroute del gateway por pistas `not_leader` y sondeo; ventana acotada `T_FAILOVER` ≤ 10 s con 503 reintentable (C1) | Cero interrupción no es alcanzable con un líder por shard. Medido: 1,1–1,5 s en local; 1,1–1,8 s en el Compose con dos fallos a la vez (RJ-05, tiempos calibrados en RJ-04, código final), y 2,7 s en un shard con voto dividido; con dos nodos congelados, 2,6–7,8 s, por los plazos con que el cliente los descarta |
| Ordenación de escrituras | `seq` del primario (Ray no ordena las llamadas) | Relojes / vectores de versión / secuencia del líder | Índice del log por shard = `seq` del token (D06) | Un escritor por shard: orden total sin relojes |
| Lecturas `strong` | Solo el primario | Lease de líder / ReadIndex / pasar por el log | ReadIndex tras la no-op del término | No depende de relojes, a diferencia de un lease |
| Error de disco | No aplicaba | Seguir vivo rechazando / detener el proceso | Detener el proceso (salida 70): es un crash más (C4-1) | Tras un `fsync` fallido no se sabe qué hay en disco; seguir es el error "fsyncgate" |
| Compactación del log | No aplicaba | Snapshots + `InstallSnapshot` / snapshot local solo para arrancar / sin compactar | Sin compactar y sin snapshot local (A5; J-07 descartada) | A esta escala el log cabe en disco y memoria (≈ 640 MB por nodo con 130 000 escrituras, R-16), y reaplicarlo es rápido: un nodo con 132 000 entradas está listo en 2,5 s. Un snapshot solo acortaría ese arranque, a cambio de un segundo formato durable y más riesgo en la recuperación. Coste: memoria y arranque crecen con la historia |
| Concurrencia en la réplica | Actor async + `seq` | Locks / copy-on-write / un hilo por réplica | Un hilo de máquina de estados por réplica; el bucle asyncio solo para E/S (D12) | Lecturas coherentes sin locks. Coste medido: las búsquedas de un nodo comparten el GIL (con 100 000 vectores, ~27 búsquedas/s sin parciales en el Compose; objetivo declarado 25/s, §1.6) |
| Degradación de las búsquedas | `asyncio.wait_for` + `ray.cancel` | Esperar / fallar / parcial | Plazo global + timeout por intento + un *hedge* + parcial marcado (D09) | Por encima de la capacidad, las respuestas siguen dentro del plazo y marcadas |
| Colecciones | Actor `Catalog` cargado de la config | Config estática / catálogo replicado | Config estática (C3) | Sin un grupo de consenso de metadatos; la API ya admite añadirlo |
| Lenguaje | Python | Python / Go | Python 3.12 (D18) | Reutilización del núcleo, el SDK y los tests de la Fase 1, y comparación Ray/nativo con el lenguaje constante; las bibliotecas solo dan transporte y cálculo. Coste: el GIL limita las búsquedas de un nodo |

**Por qué Python y no Go**, la opción normal según la metodología. Los mecanismos distribuidos
son todos nuestros y están a la vista: el consenso (`src/dvs/native/raft/`), la réplica, la
persistencia, el seguimiento de líderes, el failover del cliente. Las bibliotecas solo dan
transporte y formato: `grpcio` mueve mensajes con un plazo, `asyncio` reparte el tiempo de un
proceso y NumPy calcula distancias; ninguna replica, elige ni decide nada distribuido. Quedarse en
Python permitió reutilizar el núcleo del shard, el SDK y los tests de la Fase 1, y comparar Ray
con la versión nativa con el lenguaje fijo. El coste es medido: el índice exacto de un nodo
calcula sus búsquedas en serie por el GIL, y el clúster da unas 27 búsquedas/s sin parciales con
100 000 vectores (§1.6, RJ-04); Go habría usado todos los núcleos. No se usa Faiss: el índice es
NumPy, con distancias calculadas siempre en el mismo orden para que sean idénticas bit a bit en
todas las réplicas (G9).

## A.2 Mecanismos que no se implementan, y por qué

| Mecanismo | Por qué no hace falta aquí |
|---|---|
| Scheduler dinámico, autoscaling, object store | No hay trabajos que mover: cada búsqueda va a todos los shards y cada escritura a su líder. Los resultados viajan en la respuesta de la RPC |
| Gossip / SWIM, DHT (Chord, Kademlia) | Con 5 nodos todos conocen el mapa completo y el lookup es de un salto; gossip sería una segunda fuente de verdad junto a Raft |
| Cambio de membresía de Raft y transferencia de liderazgo | La membresía es fija (D11). Declarado: un nodo perdido para siempre deja su grupo con 4 réplicas; los líderes pueden concentrarse en un nodo (observado y medido, R-16) |
| `InstallSnapshot` | El log no se compacta (A5): un nodo atrasado se pone al día con `AppendEntries` |
| Snapshot local para arrancar antes (J-07) | El arranque ya tarda 2,5 s con 132 000 entradas; no mejora ninguna garantía ni ahorra memoria |
| 2PC / sagas | Ninguna operación toca más de un shard (D01) |
| Relojes vectoriales, CRDT | Un único escritor por shard; la minoría no acepta escrituras desconectadas |
| Leases de líder, sincronización de relojes | La corrección no depende de relojes: `strong` usa ReadIndex y el orden lo dan término e índice |
| Snapshot global entre shards | Costaría coordinar los shards en cada búsqueda; se declara como no garantía (G10) |
| Reparar una réplica con el disco perdido | Una réplica vacía vota y podría elegir a un líder sin una escritura confirmada: queda fuera del modelo (§1.4) |


---

# Referencias y avisos de terceros

## Trabajos en los que se apoya el diseño

- **Raft.** D. Ongaro y J. Ousterhout. *In Search of an Understandable Consensus Algorithm*.
  USENIX Annual Technical Conference (ATC '14), 2014, pp. 305–319. Es la base de §3.4; las
  "Figuras 2 y 8 del artículo" que citan §3.4 y §4 son las de este trabajo.
- **Pre-voto, *check quorum* y ReadIndex.** D. Ongaro. *Consensus: Bridging Theory and
  Practice*. Tesis doctoral, Stanford University, 2014. De ahí salen las tres extensiones de Raft
  que usa el núcleo: el pre-voto y el *check quorum* (D05) y ReadIndex (D08).
- **Peticiones de respaldo (*hedge*).** J. Dean y L. A. Barroso. *The Tail at Scale*.
  Communications of the ACM 56(2), 2013, pp. 74–80. Es la idea de D09: repetir en otra réplica
  un intento que tarda más que el percentil esperado.
- **Sincronización de relojes por ida y vuelta.** F. Cristian. *Probabilistic clock
  synchronization*. Distributed Computing 3(3), 1989, pp. 146–158. Es el método con el que §5.3
  pone en un solo reloj al cliente y a los nodos.

## Sistemas citados como comparación

Faiss (Meta, licencia MIT), Milvus (LF AI & Data Foundation, Apache 2.0) y Weaviate (Weaviate
B.V., BSD-3-Clause) aparecen como referencias de diseño en la introducción y en el registro de
decisiones. No son dependencias del proyecto y no se usa su código. Ray (Anyscale, Apache 2.0)
es el runtime de la Fase 1; la Fase 2, que describe este informe, no lo usa: la imagen nativa
falla al construirse si `ray` se puede importar.

## Software de terceros que usa la Fase 2

Se usa sin modificar, como bibliotecas o herramientas:
- **Bibliotecas:** Python 3.12 (PSF), NumPy (BSD), gRPC para Python (`grpcio`, Apache 2.0),
  Protocol Buffers (`protobuf`, BSD-3-Clause), FastAPI (MIT), Uvicorn (BSD-3-Clause), Pydantic
  (MIT), PyYAML (MIT) y HTTPX (BSD-3-Clause).
- **Pruebas:** pytest (MIT) e Hypothesis (MPL 2.0).
- **Despliegue:** Docker Engine y Docker Compose (Apache 2.0). La imagen parte de
  `python:3.12-slim` (Debian) e instala `iproute2`, `iptables` y `procps` (GPL), que solo usan los
  ganchos de fallos; se ejecutan como programas aparte. En Windows, Docker Desktop se usó solo
  como entorno de desarrollo y de medición.

Las versiones exactas y las licencias declaradas están en el README del repositorio (sección
"Uso de IA, terceros y licencias") y en `deploy/native/constraints-image.txt`. Los nombres y
marcas pertenecen a sus titulares. El proyecto es independiente y no está afiliado, patrocinado
ni respaldado por ellos.

## Uso de herramientas de IA

Declarado en [`ai_use.yaml`](../../ai_use.yaml): herramientas, actividades en las que se usaron y
cómo se verificó lo que produjeron. Cada integrante es responsable de entender, probar y poder
modificar todo lo entregado, incluida la parte asistida.


---

# Códigos internos

El informe nombra algunas piezas con un código corto. Esta tabla dice qué es cada uno y dónde se
detalla dentro del repositorio; ninguno remite a material fuera de él.

## Garantías, decisiones y acuerdos

| Código | Qué es | Dónde |
|---|---|---|
| **G1–G10** | Garantías del contrato observable: G1 escritura confirmada no se pierde; G2 reintento seguro; G3 vector y metadatos juntos; G4 una historia por shard; G5 `eventual`; G6 `read_your_writes`; G7 `strong`; G8 plazo y parciales marcados; G9 top-k exacto; G10 sin snapshot global (no garantía) | §1.3 y [`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md) §5 |
| **D01–D19** | Decisiones de diseño: D01 particionado; D02 scatter-gather; D03 filtros dentro del shard; D04 índice exacto; D05 Raft por shard con RF = 5; D06 orden e identidad sin relojes; D07 idempotencia; D08 niveles de lectura; D09 degradación (plazo, *hedge*, parciales); D10 durabilidad; D11 descubrimiento y membresía; D12 un hilo de aplicación por réplica; D13 *backpressure*; D14 comunicación; D15 puntos de entrada sin estado; D16 seguridad; D17 observabilidad; D18 lenguaje; D19 despliegue | [`../00_introduccion.md`](../00_introduccion.md) §5 |
| **C1** | Ventana de failover acotada: durante una elección las escrituras del shard dan 503 reintentable; `T_FAILOVER` ≤ 10 s | §1.3, §3.4 |
| **C3** | Las colecciones se declaran en la configuración, sin catálogo dinámico | §6 |
| **C3-1**, **C3-2** | Pre-voto (una réplica aislada no sube su término) y *check quorum* (un líder sin mayoría renuncia solo) | §3.4 |
| **C4-1**, **C4-2** | Un error de disco detiene el proceso (salida 70); una réplica lista en la minoría sigue sirviendo `eventual` sin límite | §3.3, §3.5 |
| **A1–A10** | Acuerdos de interfaz entre las piezas: A1 topología, nombres y puertos; A2 configuración; A3 contrato gRPC interno; A4 semántica de las respuestas del nodo; A5 interfaz de persistencia; A6 arranque; A7 estado de administración; A8 logs; A9 ganchos de fallos; A10 propiedad de carpetas | [`../PLAN_FASE2.md`](../PLAN_FASE2.md) §2; versión de referencia en [`../interfaces_internas.md`](../interfaces_internas.md) §10–§15 |

## Tareas y experimentos

Los códigos de tarea remiten a [`../PLAN_FASE2.md`](../PLAN_FASE2.md), donde cada tarea cerrada
lleva su nota con lo decidido y lo medido. La evidencia está en
[`../../experiments/results/f2/`](../../experiments/results/f2/).

| Código | Qué se hizo | Evidencia principal |
|---|---|---|
| **R-15** | Integración con 5 procesos nodo reales en local: elección, `kill -9` del líder, reinicio desde disco, partición 2\|3 | `make test-native` (`tests/integration/native/`) |
| **R-16** | Rendimiento del nodo con 100 000 vectores: escritura, búsqueda, reinicio, memoria | `r16-perf/` (`make perf-native`) |
| **R-17…R-19** | Fichas §3.3–3.5, §5.1–5.2 y registro de decisiones | este informe |
| **J-07** | Snapshot local: descartado con justificación | §6, fila "Compactación del log" |
| **J-12** | SDK con failover entre los 5 gateways | `tests/unit/native/test_gateway_failover.py` |
| **J-15** | Checker de historias (G1–G7) | `experiments/history_checker.py` |
| **J-20** | Fichas §3.1, §3.2, §3.6, §3.7 y §3.9 | este informe |
| **RJ-01** | `kill -9` del storage del líder en el Compose con 4 escritores | `f2-rj01-kill9/` |
| **RJ-04** | Calibración de plazos y capacidad | `rj04-calibration/` |
| **RJ-05…RJ-07** | Un par de fallos por clase de §5.2; recuperación con 100 000 vectores; partición 2\|3 | `rj05-07-summary/` y `f2-rj05-*`, `f2-rj06-*`, `f2-rj07-*` |
| **RJ-08** | Traza real de §4 | `f2-rj08-trace/` |
| **RJ-09** | Par representativo y tres nodos (§5.3–5.5) | `f2-rj09-*` |
| **RJ-14** | Lecturas en los tres niveles con el fallo activo: caída del líder, dos nodos y partición 2\|3 | `rj14-reads/` y `f2-rj14-*` |
| Revisión de la fase | Reconexión de un nodo que vuelve (IP fijas), recuperación como rango, pausa de dos nodos, pérdida del 5 % y E3 contra la Fase 2 | `review-h2-reconnect/`, `review-final/`, `f2-review-e-*`, `f2-pause-pair/`, `f2-f4-loss5/`, `f2-e3/` |
| **E1, E3** | Experimentos de la Fase 1: carga mixta con caídas; lecturas y escrituras concurrentes sobre los mismos ids (G3) | [`../../experiments/results/f1/`](../../experiments/results/f1/) |

## Otros

- **F1** y **F2**, a secas, son la Fase 1 (con Ray) y la Fase 2 (nativa). **F5**, **F7**, **F16**
  y **F17** son escenarios del vocabulario común del curso (partición, heal, sobrecarga,
  amplificación por reintentos).
- **S** = número de shards (8); **RF** = réplicas por shard (5); **mayoría** = 3.
- **`T_FAILOVER`**: tiempo desde el fallo hasta que el shard afectado vuelve a aceptar escrituras.
