# Plan de trabajo — Fase 3 (verificación, comparación y defensa)

> **Peso: 35 %** de la nota: campaña de fallos y carga 10 %, análisis de garantías 5 %,
> comparación Ray/nativo 5 %, defensa individual 10 %, reproducibilidad, informe y disclosure 5 %.
> **Fecha:** la defensa oral según el calendario oficial de exámenes (primera semana; segunda
> semana para la revalorización). Calendario en [`README.md`](README.md).
>
> La pregunta cambia de *¿funciona el caso normal?* a *¿qué garantiza el sistema bajo los fallos y
> cargas relevantes, y qué evidencia lo respalda?* Esta fase **no** es para añadir features.
> Mismo reparto que en la Fase 2: **R** (Ronald), **J** (Josué) y **RJ** (conjuntas). Casillas
> `[x]` al cerrar cada tarea, con una nota breve de lo decidido y lo medido.
>
> **Estado:** aprobado por Ronald; Josué lo revisa al empezar su línea (un cambio de acuerdo, como
> en la Fase 2, va en un PR que solo toque ese acuerdo).

## 0. Reglas de la fase

- **Lo entregado no cambia.** El tag `v2-native` marca la versión de la Entrega 2.
  Cualquier cambio de código de esta fase entra en `main` **después** de ese tag, con su PR.
- **El contrato sigue congelado** ([`fase1_ray/01_contrato_api.md`](fase1_ray/01_contrato_api.md))
  y los tests de contrato pasan sin cambios contra F1 y F2.
- **Solo se cambia código si la campaña lo justifica**: hipótesis, medida antes y después con el
  mismo escenario, y el cambio en el registro de decisiones. Si no, se declara como límite.
- **Cada experimento lleva el registro de la metodología**: escenario, workload, afirmación,
  predicción, configuración, disparo, evidencia, resultado, conclusión e incertidumbre.
  **La predicción se escribe y se versiona antes de ejecutar.**
- **Todo se reproduce con una orden** desde un clúster nuevo, y la evidencia legible por máquina
  queda en `experiments/results/f3/`.
- **Cuando un resultado no cuadra, se investiga hasta la causa** antes de darlo por bueno.
- **Anfitrión en calma.** La máquina de las medidas (un portátil) se congela segundos por su
  firmware en los primeros minutos de carga (evidencia final de la Fase 2:
  `experiments/results/f2/rj05-07-summary/README.md`). Cada tanda empieza con una ejecución de
  calentamiento; cada ejecución registra el ritmo de interrupciones ACPI y los avisos del kernel;
  una ejecución con parciales de cobertura 0 por todos los gateways a la vez, o con elecciones
  antes del fallo, se investiga y, si es el anfitrión, se repite y se declara.
- No romper nada: `make check`, `make test-native` y `make test-integration` en verde.
- `★` = imprescindible para la defensa; lo que no lo lleva es lo primero que se recorta.

## 1. Punto de partida

La Fase 2 cerró con evidencia de muchos escenarios del vocabulario del curso, ya sobre el código
entregado (`v2-native`): la evidencia final de la revisión repitió RJ-05…RJ-07 y RJ-09 en Linux y
añadió la pausa de dos nodos, la pérdida del 5 % y E3 contra la Fase 2
(`experiments/results/f2/rj05-07-summary/`, `experiments/results/f2/review-final/`). Lo que le
falta es, sobre todo, **la predicción escrita antes**, una orden por escenario y el registro
completo. La campaña de la Fase 3 los **vuelve a ejecutar con un solo catálogo sobre el código
final de esta fase** (que cambia si entra J3-08, §5) y cita la evidencia de la Fase 2 como el
"antes".

| Escenario | Evidencia de la Fase 2 | Qué falta |
|---|---|---|
| F0 baseline, capacidad | RJ-04 (capacidad 1–8 clientes, 10 min de carga sostenida) | Mismo workload en F1 para comparar |
| F1/F15 caída de un nodo / del líder | RJ-01 (`kill -9`), RJ-05 clases C y D, RJ-09; un solo nodo líder en RJ-06 y RJ-14 | Catálogo con predicción; F1 con un solo nodo que no lidere nada |
| F2 crash + restart | RJ-06 (100 000 vectores: listo en 2,4 s); clase E (1,6–2,1 s tras 10 s caído) | Catálogo con predicción |
| F3 nodo lento | J-16, RJ-04 (`write`), RJ-12 (`netem` con `scope=all` y `scope=cluster`) | Detector bajo retraso creciente (P8); `netem` en el nodo que más lidera |
| F3 variante: fallo gris (nodo congelado) | RJ-12 (`proc-pause`, Docker Desktop); pausa de dos nodos en Linux (`f2-pause-pair`: escrituras de nuevo a 2,6–7,8 s) | El lado de las búsquedas, con clientes de plazo menor que la pausa (R3-08) |
| F4 pérdida de paquetes | 5 % en un nodo con `scope=cluster` (`f2-f4-loss5`: 0 elecciones, 0 parciales, p99 de 72 a 102 ms), sin predicción escrita antes | 20 %, y en el nodo que más lidera; con predicción |
| F5/F7 partición y heal, P4 líder zombi | RJ-07 (dos particiones 2\|3); 7 parciales con cobertura 0 por partición al cortar (informe §5.2) | Particiones en varias piezas (F6); repetir tras J3-08 |
| F8/F9 respuesta perdida, duplicado | Tests de J-12 (`test_gateway_failover.py`), checker (`duplicate_applied`) | **Experimento** en el Compose |
| F10 descubrimiento obsoleto | RJ-08 (pista `not_leader`), RJ-09 (sondeo); en la pausa, 4 escrituras esperaron 2,5 s al líder congelado en caché y dieron 504 | Escenario propio |
| F11 lectura de réplica atrasada, P5 | RJ-08 (traza `stale` → líder); RJ-14 (los tres niveles con el fallo activo: 0 violaciones) | Ventana medida con `eventual` frente a RYW y `strong` |
| F12 escrituras concurrentes conflictivas | Ninguna: en E3 (`f1-e3`, `f2-e3`) cada id tenía un solo escritor, así que prueba lecturas durante escrituras (G3), no conflictos ([`01`](fase3_verificacion/01_campana_fallos_carga.md)) | W3 (*hot shard*); E3, ya arreglado, sin fallos y con la caída del líder en medio |
| F16/F17 sobrecarga y amplificación | RJ-04 (8 clientes: 74 % parciales, 0 fuera de plazo; 7,2 *hedges* por búsqueda) | Trabajo útil (`full_per_second`) con y sin *hedge* |
| F20/F21 operación no autorizada, replay | Tests de contrato y de la API | Escenario contra F2 |
| P1 dos fallos por clase | RJ-05 (8 ejecuciones, código entregado), RJ-09, escenario de la revisión ×3 | Catálogo con predicción, sobre el código final de la Fase 3 |
| P2 shard no disponible | RJ-03 (`native-delay`), RJ-09 (3 nodos) | Ejecutar `P2-un-shard` y `P2-tres-nodos` |
| P3 recall frente a cobertura | — | Ejecutar `P3-1-shard`, `P3-2-shards` y `P3-4-shards` |
| P6 `kill -9` durante una carga masiva | — | **Todo** |
| P9 reinicio simultáneo de los 5 nodos, y de 2 | `f2-restart-all`: los 5, tres veces: 0 respuestas incompletas sin marcar y 0 de 120 réplicas listas antes de tiempo (17 y 96 antes del arreglo) | Catálogo con predicción; con 2 nodos |
| P7 reinicio en mitad de una votación | Tests de R-04 (voto persistido) y fuzz de Raft | Declarar como cubierto por tests deterministas |
| F13/F14 (2PC), F18 (churn), F19 (CRDT) | No aplican: sin operaciones entre shards (D01), membresía estática (D11), la minoría no escribe | Solo la justificación |

## 2. Acuerdos de la fase

### B1. Catálogo de escenarios

Un fichero de catálogo, `experiments/scenarios_f3.yaml`. Cada entrada tiene:
- el ID del curso (`F3`, `P6`…);
- el workload y los argumentos del runner, y el fallo con la sintaxis del inyector;
- la afirmación bajo prueba y la **predicción**;
- quién la escribió.

La predicción se commitea **antes** de la primera ejecución: así el historial de git prueba que se
escribió antes.

### B2. Una orden por escenario y una para todos

- `make exp-native SCENARIO=<ID>` ejecuta un escenario sobre un clúster nuevo, archiva la
  evidencia y escribe su registro.
- `make campaign-f3` (`experiments/campaign_f3.sh`) los ejecuta todos.
- `make exp SCENARIO=<id>` sigue siendo el de la Fase 1, sin cambios.

### B3. Registro automático

Cada ejecución escribe un `record.md` con los 10 campos de la metodología:
- **del catálogo:** escenario, workload, afirmación y predicción;
- **del `run.json`:** configuración, disparo y evidencia;
- **a mano**, al revisarlo: resultado, conclusión e incertidumbre.

Un test comprueba que ningún `record.md` archivado tiene un campo vacío.

### B4. Números que se reportan siempre

QPS, número de vectores y dimensión, S y RF, p50/p95/p99 (global y por gateway), fracción de
parciales y recall@k, retraso de replicación, failover y recuperación.

### B5. Resultados

`experiments/results/f3/<ID>/`, con el mismo formato que la F2 (`archive.py`). El resumen de la
campaña se genera a partir de los `record.md` hacia
[`fase3_verificacion/01_campana_fallos_carga.md`](fase3_verificacion/01_campana_fallos_carga.md).

---

## 3. Infraestructura (va primero)

- [ ] **J3-01** ★ — Catálogo (B1), `make exp-native` y `campaign_f3.sh` (B2), `record.md` (B3) con
  su test. Además, por la regla del anfitrión (§0): `campaign_f3.sh` empieza con una ejecución de
  calentamiento, y cada `run.json` guarda el ritmo de interrupciones ACPI
  (`/sys/firmware/acpi/interrupts/sci` antes y después) y los avisos del kernel de la ventana
  (`journalctl -k`). Hecho cuando: un escenario de prueba (F0 corto) se ejecuta desde cero con una
  orden y deja su registro con los campos automáticos rellenos.
  - Preparado (2026-12-24), con tests sobre un Docker simulado; formato en
    [`interfaces_internas.md` §16](interfaces_internas.md):
    - catálogo con una entrada por ejecución; `SCENARIO` admite el nombre o el ID del curso;
    - `make exp-native` se niega a ejecutar sin la predicción commiteada, y el registro cita el commit
      que la fijó;
    - papeles `leader:most` e `idle:N` en el inyector, para F1, F4, F15, P1 y P8;
    - una ejecución que no prueba nada no se archiva; `--probe-reads` va encendido en los fallos, y se
      cuentan las réplicas listas antes de tiempo;
    - `config` por entrada (apagar el *hedge* en F17) y `minority_probe` por varios gateways (F6a).

    Ensayado (`--rehearsal`, sin valor de evidencia) en un clúster real de Docker Desktop: `F0-prueba`; el
    nodo que más lidera junto con el gateway de un nodo libre; y una partición 2|3 con la sonda de la
    minoría por dos gateways. Los tres dejaron su registro con los campos automáticos rellenos.

    Falta: `make exp-native SCENARIO=F0-prueba` en Linux, donde se ven las interrupciones ACPI y los avisos
    del kernel. El resumen de la campaña hacia `01` (B5) se hace cuando haya registros.
- [x] **J3-02** — Workloads y opciones que faltan en el runner nativo:
  - **W3**, *hot shard*: ids que caen todos en un shard;
  - **W4**, mezclas 95/5 y 30/70 de búsquedas y escrituras;
  - **W5**, *fan-out*: k alto y filtros poco selectivos;
  - **plazo del cliente configurable** (`--client-timeout`): hoy los clientes de la carga esperan
    10 s por intento, tanto como una pausa de 10 s, y en `f2-pause-pair` se quedaron colgados toda
    la pausa, así que no se vio el lado de las búsquedas.

  Hecho cuando: cada uno tiene un test contra el stub (dep: J3-01).
  - Hecho (2026-12-25), con sus tests en `tests/unit/test_workloads.py`; opciones en
    [`interfaces_internas.md` §16](interfaces_internas.md):
    - `--scenario mix --write-percent P`, para W4 y también para **W2** (80/20), que estaba definido y no
      existía: E1 es 50/50. Todos los clientes toman la siguiente operación de una lista común, de modo que
      la proporción es la misma en todo momento;
    - `--hot-shard N`, para la mezcla (W3) y para E3;
    - `--filter-percent P` con `--k` hasta 100 (W5); el recall se mide contra los vectores que pasan el
      filtro;
    - `--client-timeout S`, solo para los clientes de la carga;
    - **F12 con la caída del líder:** el runner ya acepta E3 con fallos.
  - Arreglado de paso:
    - E3 no producía conflictos: cada id tenía siempre el mismo escritor. Ahora los hay y se cuentan
      ([`01`](fase3_verificacion/01_campana_fallos_carga.md), F12). La evidencia archivada no se toca;
    - el checker de historias tomaba por violación (`phantom`) un empate exacto de reloj entre una
      lectura y la escritura que vio. Solo pasa con relojes de saltos gruesos, como el de Windows.
  - Ensayado (sin valor de evidencia) en un clúster real de Docker Desktop: W3, con las 500 escrituras en
    s0 y 96 conflictos; W5; E3 con la caída del líder de s0, con 530 conflictos, 21 de ellos durante el fallo,
    y 0 mezclas; y la mezcla 95/5 con n1 congelado y clientes de 2 s. En los cuatro, 0 violaciones y 0
    escrituras perdidas.
- [ ] **R3-01** ★ — Escribir en el catálogo la afirmación y la predicción de los escenarios de la
  línea R (§4), **antes** de ejecutarlos (dep: J3-01).
  - Hecho: las predicciones, con su criterio de refutación, versionadas en
    [`fase3_verificacion/05_predicciones_linea_r.md`](fase3_verificacion/05_predicciones_linea_r.md).
    Revisadas con la evidencia final de la Fase 2 (tiempos de failover contra lo medido, voto dividido,
    fallo gris, F6 y P9). Falta: pasarlas al catálogo cuando exista.
- [ ] **J3-03** ★ — Lo mismo para los de la línea J (dep: J3-01).
  - Hecho (2026-12-26): F4, F8, F9, F10, F12, F20, F21, P2, P3, W2 y W3, en `experiments/scenarios_f3.yaml`.
    F9 se envía de dos formas: las dos copias a la vez, y la segunda 3 s después con el líder caído en
    medio, para comprobar que la deduplicación va en el log y no solo en la memoria del líder. Falta: F0,
    F3 y F16, cuando se decida J3-08.

## 4. Campaña

Cada fila es un escenario del catálogo con su registro. **R** = consenso, réplica y recuperación;
**J** = red, cliente, gateway y seguridad. Lo que ya está en la Fase 2 se repite sobre el código
final con el catálogo: cuesta poco (unos minutos por escenario, salvo los de 100 000 vectores) y
así cada resultado lleva su predicción escrita antes.

### 4.1 Campaña mínima común (metodología)

| # | Escenario | Quién | Workload | Afirmación |
|---|---|---|---|---|
| 1 | **F0** baseline | J | E1 y E2 con 5 000 y 100 000 vectores | Latencias, QPS y recall de referencia (recall = 1) |
| 2 | **F1** caída de un nodo seguidor; **F15** caída del nodo líder de shards | R | E1 | Búsquedas con cobertura completa; escrituras tras `T_FAILOVER` |
| 3 | **F2** crash + restart con 100 000 vectores | R | E1 grande | Vuelve solo, se pone al día y queda listo; se mide el tiempo |
| 4 | **F3** nodo lento (`netem` 200 ms, `scope=cluster`); **F4** pérdida del 5 % y del 20 %, en un seguidor y en el nodo que más lidera (el 5 % en un nodo ya está: `f2-f4-loss5`) | J | E2 y E1 | El *hedge* contiene el p99; G8; 0 elecciones espurias |
| 5 | **F5** partición 2\|3, **F7** heal, **P4** líder zombi | R | E1 + sonda por la minoría | La minoría no confirma; truncado tras el heal; 0 elecciones al volver |
| 6 | **F8** respuesta perdida (`proc-kill` de un gateway con escrituras en vuelo); **F9** entrega duplicada (mismo `request_id` repetido por dos gateways a la vez, y otra vez tras caer el líder) | J | SDK escritores | Mismo token, ninguna aplicación doble (checker) |
| 7 | Carga concurrente: W2 + **W3** (*hot shard*) + **F12** (E3 con escritores que coinciden en el mismo id, sin fallos y con la caída del líder del shard en medio) | J | E3, W3 | Sin mezclas vector/metadatos; última escritura del líder |
| 8 | **F16** sobrecarga sostenida + **F17** amplificación | R + J | E2 por encima de la capacidad | Respuestas dentro del plazo y marcadas; 429 de la admisión; trabajo útil con y sin *hedge* (`full_per_second`) |

### 4.2 Resto del vocabulario del curso

- [ ] **R3-02** — **F6**: particiones en las que ningún lado es especial. Con 5 nodos no hay dos mitades
  iguales: el equivalente es `n1,n2|n3|n4,n5`, donde nadie tiene mayoría (F6b), y `n1|n2|n3,n4,n5` es el
  caso intermedio (F6a). Qué shards siguen escribiendo, y por qué.
- [ ] **J3-04** — **F10**: un gateway con el líder viejo en caché. Por ejemplo, justo después de
  que el líder renuncie (`proc-pause` del líder, o el heal de una partición), antes del siguiente
  sondeo: la réplica responde `not_leader` con la pista y el gateway reintenta allí.
  Hay que medir cuántas escrituras pagan ese salto. Con un líder congelado no hay pista: en
  `f2-pause-pair`, 4 escrituras esperaron los 2,5 s del gateway y dieron 504.
  - Fallo elegido (2026-12-26): `proc-kill` del storage que lidera. En los logs de la Fase 2, congelar al
    líder dio 0 reenvíos en 3 ejecuciones (cuando despierta, el sondeo ya corrigió a todos), curar una
    partición dio entre 0 y 8, y matar el proceso, entre 5 y 12: vuelve en 1 s como seguidor y contesta, y
    los 5 gateways aún le escriben. Tiene que revivir antes de la elección: en una máquina lenta (3 s) no
    hay reenvíos y la ejecución no prueba nada.
  - La medida ya existe: `stale_leader` en `run.json`, en todas las ejecuciones, también en las
    particiones de R ([`interfaces_internas.md` §16](interfaces_internas.md)). Falta ejecutarla.
- [ ] **R3-03** — **F11/P5**: ventana de lectura obsoleta medida: un upsert seguido de una
  búsqueda inmediata con `eventual`, con token (RYW) y con `strong`, y cuántas veces no se ve.
  La parte **con fallos** (lecturas en los tres niveles durante la caída del líder y la partición)
  se hizo en la Fase 2 (RJ-14, `rj14-reads/`); aquí queda medir la ventana sin fallos, con el retraso controlado.
  - La carga ya existe (2026-12-25): `{scenario: read-back, read-after: "0,50,150", queries: 200, clients: 6}`
    ([`interfaces_internas.md` §16](interfaces_internas.md)). Lee **por id**, como la predicción de
    [`05`](fase3_verificacion/05_predicciones_linea_r.md): la respuesta trae la versión y el checker la juzga.
    Falta la entrada del catálogo y ejecutarla. Ensayada en Docker Desktop, sin valor de evidencia: 0
    violaciones y todas las redirecciones de los logs explicadas por una lectura.
- [ ] **J3-05** — **F20/F21** contra F2: clave inválida, colección sin permiso y replay de una
  mutación autenticada (dedup).
  - Decidido (2026-12-26): los dos con el nodo que lidera s0 caído en medio. F21 repite cada escritura de
    cuatro maneras: idéntica, alterada, con una clave que solo lee y sin clave.
  - Las cargas ya existen: `{scenario: replay, resend-after: D}` para F21, e `intruders: true`, que se suma a
    cualquier carga, para F20 ([`interfaces_internas.md` §16](interfaces_internas.md)). Falta ejecutarlas.
  - Al prepararlo salió un agujero, ya cerrado: el gateway leía el cuerpo antes de mirar la clave, y 40 MB
    enviados sin clave lo dejaban 6 s sin atender a nadie. Ahora mira la clave primero (contrato v1.3).
  - Quedan como límites declarados: sin TLS, quien captura una petición tiene también su clave y puede
    escribir con ella (la deduplicación frena la repetición, no el robo); quien tiene clave puede enviar un
    cuerpo enorme, porque no hay tamaño máximo; y un rechazo no deja rastro en los logs ni cuenta para
    ningún límite de intentos.
- [ ] **RJ3-01** — F13/F14, F18 y F19: la justificación de por qué no aplican, en `01`.

### 4.3 Campaña específica de P19

- [ ] **R3-04** ★ — **P1**: los pares por clase de §5.2 del informe (`rj05_07.sh` pasado al
  catálogo), sobre el código final de la Fase 3, con la predicción escrita antes. El "antes" es la
  evidencia final de la Fase 2 (`rj05-07-summary/`, código `v2-native`).
- [ ] **J3-06** ★ — **P2**: shard no disponible: 3 nodos caídos (RJ-09) y `native-delay` sobre las
  5 réplicas de un shard, con `allow_partial` a `true` y a `false`.
  - Preparado (2026-12-26): `P2-un-shard` y `P2-tres-nodos`, con `strict-half: true`
    ([`interfaces_internas.md` §16](interfaces_internas.md)). Falta ejecutarlos.
- [ ] **J3-07** ★ — **P3**: recall@k frente a cobertura. Con un shard fuera, recall ≈ la fracción
  del top-k verdadero que vive en los shards presentes. Es la métrica que distingue este dominio.
  - Preparado (2026-12-26): con 1, 2 y 4 shards fuera. Cada respuesta se compara con la exacta de los
    shards que contestaron, y el recall esperado está calculado antes de ejecutar: 0,858, 0,746 y 0,493.
    Falta ejecutarlos.
- [ ] **R3-05** — **P6**: `kill -9` del storage del líder en mitad de la carga de 100 000 vectores
  por lotes. Qué queda confirmado, quién lo recupera, nada perdido, y cuántos `AppendEntries`
  rechazados (hallazgo de RJ-04). El cargador ya reintenta lo no
  confirmado con el mismo `request_id` (`load_with_retries`); falta poder **inyectar durante la
  carga**, porque el runner solo inyecta cuando empieza el workload.
  - Ya se puede (2026-12-25): con `{scenario: load, vectors: 100000, clients: 1, fault-after: 30}` la carga
    masiva es la carga de trabajo, con sus sondas de escritura y de lectura
    ([`interfaces_internas.md` §16](interfaces_internas.md)). En RJ-06 duró 64 s: a los 30 s va casi por la mitad.
    Falta la entrada del catálogo y ejecutarla.
    Ensayada en Docker Desktop con 4 000 vectores, sin valor de evidencia, matando el storage del líder y
    el nodo entero: todo confirmado, 0 violaciones, 0 perdidas y lotes confirmados solo en parte.
- [x] **R3-06** — **P7**: reinicio en mitad de una votación. Se declara cubierto por los tests
  deterministas (voto persistido antes de responder; fuzz con 500 semillas) y se cita.
  - Hecho en [`01`](fase3_verificacion/01_campana_fallos_carga.md): por qué un `kill -9` externo no
    acierta en la ventana, qué test cubre cada paso y qué queda fuera.
- [ ] **R3-07** — **P8**: detector bajo retraso: `netem` creciente (100, 300, 450, 550 y 600 ms con
  `scope=cluster`) sobre el nodo líder, hasta ver la primera elección espuria. Da el margen real
  de los plazos de Raft de RJ-04.
- [ ] **R3-08** — **Fallo gris con carga de búsquedas:** `proc-pause` del storage del líder y
  `node-pause` de dos nodos, consecutivos en la lista de réplicas (n1 y n2) y no consecutivos (n1 y
  n3), con clientes de plazo menor que la pausa (J3-02). Las escrituras ya se midieron en Linux
  (`f2-pause-pair`: líderes nuevos a 0,9–1,2 s, escrituras de nuevo a 2,6–7,8 s); falta el lado de
  las búsquedas (en Docker Desktop no se pudo, y en `f2-pause-pair` los clientes de 10 s se quedaron
  colgados) y cuánto paga el cliente por cada gateway congelado (dep: J3-02).
- [ ] **R3-13** ★ — **P9**: reinicio simultáneo de los 5 nodos, y de 2, bajo búsquedas
  (`experiments/cluster_restart.py`): ninguna respuesta incompleta sin marcar y ninguna réplica lista
  antes de aplicar su propio log. Es el escenario que destapó el error de la réplica «lista» al cerrar
  la Fase 2; el "antes" es `f2-restart-all`.

## 5. Mejoras condicionadas a la evidencia

Se hacen solo si la medida las justifica, con antes y después del mismo escenario.

- [ ] **J3-08** ★ — **Reparto de réplicas en las búsquedas** (va **antes** de la campaña, §9,
  porque cambia el camino de las búsquedas). Hoy todos los shards de una búsqueda empiezan su turno
  en el mismo nodo (`src/dvs/coordinator/routing.py`, `read_order`; visto por Josué en RJ-09, PR
  aparte), que calcula los 8 a la vez con un solo núcleo efectivo. Lo que puede mejorar es la
  **capacidad y la latencia**: antes y después con `rj04_calibration.sh capacity`. Si mejora, se
  adopta y RNF-2 se recalibra en la spec y en `02_analisis_garantias.md`; el informe entregado no se
  toca.
  - **No arregla los parciales de la partición** (corrige lo que decía este plan). Simulado con el
    coordinador real y dos nodos seguidos recién cortados, 20 búsquedas: hoy, 4 parciales con
    cobertura 0; repartiendo el turno, **20 parciales** con cobertura 0,75–0,875. Se pierden las
    mismas 32 lecturas de shard, solo que repartidas. En la partición hay que esperar **más**
    búsquedas parciales, cada una con más cobertura.
  - Lo que sí los elimina en esa simulación es un **segundo *hedge*** (0 parciales con y sin reparto):
    con dos nodos caídos, la tercera réplica siempre está viva. Coste: más carga por encima de la
    capacidad (F17). Queda **por decidir**, junto con R3-09.
  - Preparado (2026-12-24): el cambio en `read_order` con sus tests; la predicción y el criterio para
    adoptarlo, en `experiments/results/f3/j3-08-read-order/record.md`; y la orden de la medida,
    `experiments/j3_08_read_order.sh before|after`, que repite el "antes" (`v2-native`) el mismo día.
    Falta: las dos tandas en Linux y la decisión.
  - **Efecto con un nodo lento** (2026-12-25): la sospecha del gateway es por réplica y no por nodo.
    Simulado con el coordinador real y 2 clientes, las búsquedas de 120 ms o más por los gateways
    sanos pasan del 7 % al 55 % con el reparto; sin fallos, el reparto mejora. Se mide antes de
    decidir, con `STEP=slow experiments/j3_08_read_order.sh before|after`; la predicción y el
    criterio, que se suma al anterior, en `experiments/results/f3/j3-08-slow-node/record.md`.
- [ ] **R3-09** — **Presupuesto de *hedges*** (F17): solo si el escenario 8 muestra que el *hedge*
  reduce el trabajo útil por encima de la capacidad.
- [ ] **R3-10** — Control de flujo de `AppendEntries` por seguidor tras un rechazo (P6). Es lo
  primero que se recorta.

## 6. Análisis y comparación

- [x] **R3-11** ★ — [`02_analisis_garantias.md`](fase3_verificacion/02_analisis_garantias.md),
  parte de safety:
  - las afirmaciones A1–A7 con su mecanismo (`archivo:línea`), su evidencia (test o experimento)
    y sus límites observados;
  - las historias permitidas y prohibidas de cada nivel de consistencia y cómo las detecta el
    checker;
  - los invariantes y su test;
  - los puntos únicos de fallo y los supuestos residuales (una máquina, y su firmware; disco
    compartido; configuración estática).

  Hecho con el código y la evidencia de `v2-native`; se actualiza con la campaña. Dejó un hueco a la
  vista (A5: RYW y `strong` sin comprobar bajo fallos en el Compose), que cerró RJ-14 en la Fase 2.
- [ ] **J3-09** ★ — La parte de liveness y rendimiento de `02` (A8–A10) con los números de la
  campaña, y RNF-2 tal como quede tras J3-08.
- [ ] **J3-10** ★ — [`03_comparacion_ray_nativo.md`](fase3_verificacion/03_comparacion_ray_nativo.md):
  - **mismo workload** (E1/E2, misma semilla, mismo SDK) contra F1 (`make up-ray`) y F2;
  - startup, throughput, p50/p95/p99, recuperación tras crash y restart, recursos (`docker
    stats`: CPU y RSS), dependencias;
  - líneas de código por módulo con un script (`tools/loc.py`);
  - mecanismos explícitos y garantías presentes en una versión y ausentes en otra.

  Conclusión: la versión nativa es más pequeña en lo que el problema no necesita, y más fuerte en
  durabilidad, failover y particiones.

  - Hecho (2026-12-27): `tools/loc.py`, que reparte cada línea propia en un solo trabajo y dice quién lo
    hace en cada versión; `experiments/compare_f1_f2.py`, la misma carga contra las dos y contra un
    **control** (la nativa con 4 shards y 1 gateway), que separa lo que viene de la configuración de lo
    que viene de quitar Ray; la [predicción](../experiments/results/f3/j3-10-ray-native/record.md), y
    en `03`, complejidad, mecanismos, dependencias y garantías. El código propio de la nativa es unas 4
    veces mayor: «más pequeña» vale para lo que arrastra, no para lo que escribimos.
  - Ensayado en Docker Desktop, sin valor de evidencia.
  - Falta: decidir J3-08, que cambia el camino de las búsquedas, y después la ejecución oficial (3
    rondas, en Linux); volver a pasar `tools/loc.py`, y las filas medidas y la conclusión de `03`.
- [ ] **R3-12** — En `03`, las filas de recuperación y de comportamiento ante fallos. En F1, el actor
  vuelve **vacío** y el shard se queda sin primario; en F2, el nodo vuelve desde su disco y hay
  elección. Con el mismo fallo en las dos.

## 7. Defensa individual

- [ ] **RJ3-02** ★ — Completar
  [`04_preparacion_defensa.md`](fase3_verificacion/04_preparacion_defensa.md):
  - el mapa "lo que pueden pedir → dónde está";
  - el mapa "garantía → archivo:línea";
  - la lista de invariantes;
  - por qué cada plazo vale lo que vale (RJ-04);
  - las sugerencias de IA más defendibles.
- [ ] **RJ3-03** ★ — **Operar solo:** cada uno, sin ayuda, levanta el clúster, inyecta un par de
  fallos, lee `/v1/admin/status` y los logs, pasa el checker y explica el resultado. Se registra.
- [ ] **RJ3-04** ★ — **Ensayos sorpresa:** cada uno prepara 3 escenarios que el otro no ha visto;
  el otro escribe su predicción y luego se ejecutan. Se registran en §Ensayos, también los
  fallidos.
- [ ] **RJ3-05** ★ — **Modificar en vivo:** cada uno hace un cambio pequeño en una pieza del otro
  delante del otro: un operador de filtro, el `k` máximo, el plazo por defecto, un evento de log.
  Con su test.
- [ ] **RJ3-06** — **Simulacro de defensa:** cada uno explica el sistema completo en 15 minutos y
  responde preguntas del otro, sobre su propia parte y sobre la ajena.

## 8. Cierre

- [ ] **RJ3-07** ★ — Lo siguiente, todo al día:
  - el checklist de [`fase3_verificacion/README.md`](fase3_verificacion/README.md);
  - `ai_use.yaml`;
  - el README (cómo reproducir la campaña).

  Después: `make campaign-f3` desde cero en Linux, `make check`, `make test-native`,
  `make test-integration` y el contrato contra F1 y F2. Tag `v3-final`.

## 9. Orden sugerido

1. **Ya**: J3-01 → J3-02, y en paralelo J3-08 con su antes y después (el PR de Josué). R3-01 y
   J3-03 en cuanto exista el catálogo, y antes de cualquier ejecución.
2. La campaña (§4), sobre el código con J3-08 si se adopta, cada línea en lo suyo. Las ejecuciones
   son sobre clústeres nuevos y no deben solaparse en la misma máquina: una persona ejecuta y la
   otra escribe.
3. El resto de mejoras (§5: R3-09, R3-10) solo con la evidencia de §4; si alguna entra, se repiten
   los escenarios que toca.
4. El análisis y la comparación (§6) con los números finales.
5. La defensa (§7), con al menos una semana de margen antes del examen.
6. El cierre (§8).

| Hito | Criterio |
|---|---|
| H3-1 Infraestructura | Una orden por escenario, registro automático, predicciones versionadas |
| H3-2 Campaña | Los 8 de la campaña mínima y P1–P3 con registro completo |
| H3-3 Análisis | `02` y `03` completos, cada afirmación con su evidencia |
| H3-4 Defensa | Ensayos sorpresa y simulacro hechos por los dos |
