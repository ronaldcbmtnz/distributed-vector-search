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

## 0. Reglas de la fase

- **Lo entregado no cambia.** El tag `v2-native` marca la versión de la Entrega 2. Cualquier cambio
  de código de esta fase entra en `main` **después** de ese tag, con su PR.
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
- No romper nada: `make check`, `make test-native` y `make test-integration` en verde.
- `★` = imprescindible para la defensa; lo que no lo lleva es lo primero que se recorta.

## 1. Punto de partida

La Fase 2 ya dejó evidencia de muchos escenarios del vocabulario del curso, pero repartida entre
guiones distintos, con versiones distintas del código (por ejemplo, RJ-05…RJ-07 son anteriores al
arreglo de DNS de RJ-09) y sin la predicción escrita antes. La campaña de la Fase 3 los **vuelve a
ejecutar sobre el código final con un solo catálogo**, y cita la evidencia anterior como historia.

| Escenario | Evidencia de la Fase 2 | Qué falta |
|---|---|---|
| F0 baseline, capacidad | RJ-04 (capacidad 1–8 clientes, 10 min de carga sostenida) | Mismo workload en F1 para comparar |
| F1/F15 caída de un nodo / del líder | RJ-01 (`kill -9`), RJ-05 clases C y D, RJ-09 | Catálogo; F1 con un solo nodo |
| F2 crash + restart | RJ-06 (100 000 vectores) | Catálogo, código final |
| F3 nodo lento | J-16, RJ-04 (`write`), RJ-12 (`scope=cluster`), `proc-pause` | Con `scope=cluster`; detector bajo retraso (P8) |
| F4 pérdida de paquetes | — | **Todo** |
| F5/F7 partición y heal, P4 líder zombi | RJ-07 (dos particiones 2\|3) | Particiones en varias piezas (F6) |
| F8/F9 respuesta perdida, duplicado | Tests de J-12 (`test_gateway_failover.py`), checker (`duplicate_applied`) | **Experimento** en el Compose |
| F10 descubrimiento obsoleto | RJ-08 (pista `not_leader`), RJ-09 (sondeo) | Escenario propio |
| F11 lectura de réplica atrasada, P5 | RJ-08 (traza `stale` → líder) | Ventana medida con `eventual` frente a RYW y `strong` |
| F12 escrituras concurrentes conflictivas | E3 de la Fase 1 | E3 contra F2 |
| F16/F17 sobrecarga y amplificación | RJ-04 (8 clientes: 74 % parciales, 0 fuera de plazo; 7,2 *hedges* por búsqueda) | Trabajo útil (`full_per_second`) con y sin *hedge* |
| F20/F21 operación no autorizada, replay | Tests de contrato y de la API | Escenario contra F2 |
| P1 dos fallos por clase | RJ-05 (8 ejecuciones), RJ-09 | Repetir con el código final |
| P2 shard no disponible | RJ-03 (`native-delay`), RJ-09 (3 nodos) | Catálogo |
| P3 recall frente a cobertura | — | **Todo** |
| P6 `kill -9` durante una carga masiva | — | **Todo** |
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
  su test. Hecho cuando: un escenario de prueba (F0 corto) se ejecuta desde cero con una orden y
  deja su registro con los campos automáticos rellenos.
- [ ] **J3-02** — Workloads que faltan en el runner nativo:
  - **W3**, *hot shard*: ids que caen todos en un shard;
  - **W4**, mezclas 95/5 y 30/70 de búsquedas y escrituras;
  - **W5**, *fan-out*: k alto y filtros poco selectivos.

  Hecho cuando: cada uno tiene un test contra el stub (dep: J3-01).
- [ ] **R3-01** ★ — Escribir en el catálogo la afirmación y la predicción de los escenarios de la
  línea R (§4), **antes** de ejecutarlos (dep: J3-01).
- [ ] **J3-03** ★ — Lo mismo para los de la línea J (dep: J3-01).

## 4. Campaña

Cada fila es un escenario del catálogo con su registro. **R** = consenso, réplica y recuperación;
**J** = red, cliente, gateway y seguridad. Lo que ya está en la Fase 2 se repite sobre el código
final con el catálogo.

### 4.1 Campaña mínima común (metodología)

| # | Escenario | Quién | Workload | Afirmación |
|---|---|---|---|---|
| 1 | **F0** baseline | J | E1 y E2 con 5 000 y 100 000 vectores | Latencias, QPS y recall de referencia (recall = 1) |
| 2 | **F1** caída de un nodo seguidor; **F15** caída del nodo líder de shards | R | E1 | Búsquedas con cobertura completa; escrituras tras `T_FAILOVER` |
| 3 | **F2** crash + restart con 100 000 vectores | R | E1 grande | Vuelve solo, se pone al día y queda listo; se mide el tiempo |
| 4 | **F3** nodo lento (`netem` 200 ms, `scope=cluster`); **F4** pérdida del 5 % y del 20 % | J | E2 y E1 | El *hedge* contiene el p99; G8; 0 elecciones espurias |
| 5 | **F5** partición 2\|3, **F7** heal, **P4** líder zombi | R | E1 + sonda por la minoría | La minoría no confirma; truncado tras el heal; 0 elecciones al volver |
| 6 | **F8** respuesta perdida (`proc-kill` de un gateway con escrituras en vuelo); **F9** entrega duplicada (mismo `request_id` repetido por dos gateways a la vez) | J | SDK escritores | Mismo token, ninguna aplicación doble (checker) |
| 7 | Carga concurrente: W2 + **W3** (*hot shard*) + **F12** (E3 contra F2) | J | E3, W3 | Sin mezclas vector/metadatos; última escritura del líder |
| 8 | **F16** sobrecarga sostenida + **F17** amplificación | R + J | E2 por encima de la capacidad | Respuestas dentro del plazo y marcadas; 429 de la admisión; trabajo útil con y sin *hedge* (`full_per_second`) |

### 4.2 Resto del vocabulario del curso

- [ ] **R3-02** — **F6**: particiones en varias piezas o asimétricas (`n1|n2|n3,n4,n5`,
  `n1,n2|n3|n4,n5`): qué shards siguen escribiendo, y por qué.
- [ ] **J3-04** — **F10**: un gateway con el líder viejo en caché. Por ejemplo, justo después de
  que el líder renuncie (`proc-pause` del líder, o el heal de una partición), antes del siguiente
  sondeo: la réplica responde `not_leader` con la pista y el gateway reintenta allí.
  Hay que medir cuántas escrituras pagan ese salto.
- [ ] **R3-03** — **F11/P5**: ventana de lectura obsoleta medida: un upsert seguido de una
  búsqueda inmediata con `eventual`, con token (RYW) y con `strong`, y cuántas veces no se ve.
- [ ] **J3-05** — **F20/F21** contra F2: clave inválida, colección sin permiso y replay de una
  mutación autenticada (dedup).
- [ ] **RJ3-01** — F13/F14, F18 y F19: la justificación de por qué no aplican, en `01`.

### 4.3 Campaña específica de P19

- [ ] **R3-04** ★ — **P1**: los pares por clase de §5.2 del informe (`rj05_07.sh` pasado al
  catálogo), sobre el código final.
- [ ] **J3-06** ★ — **P2**: shard no disponible: 3 nodos caídos (RJ-09) y `native-delay` sobre las
  5 réplicas de un shard, con `allow_partial` a `true` y a `false`.
- [ ] **J3-07** ★ — **P3**: recall@k frente a cobertura. Con un shard fuera, recall ≈ la fracción
  del top-k verdadero que vive en los shards presentes. Es la métrica que distingue este dominio.
- [ ] **R3-05** — **P6**: `kill -9` del storage del líder en mitad de la carga de 100 000 vectores
  por lotes. Qué queda confirmado, quién lo recupera, nada perdido, y cuántos `AppendEntries`
  rechazados (hallazgo de RJ-04).
- [ ] **R3-06** — **P7**: reinicio en mitad de una votación. Se declara cubierto por los tests
  deterministas (voto persistido antes de responder; fuzz con 500 semillas) y se cita.
- [ ] **R3-07** — **P8**: detector bajo retraso: `netem` creciente (100, 300, 600 ms con
  `scope=cluster`) sobre el nodo líder, hasta ver la primera elección espuria. Da el margen real
  del plazo de elección de RJ-04.
- [ ] **R3-08** — `proc-pause` del storage del líder en Linux con carga (pendiente de RJ-12): el
  lado de las búsquedas que no se pudo medir en Docker Desktop.

## 5. Mejoras condicionadas a la evidencia

Se hacen solo si la medida las justifica, con antes y después del mismo escenario.

- [ ] **J3-08** — **Reparto de réplicas en las búsquedas.** Hoy todos los shards de una búsqueda
  empiezan su turno en el mismo nodo (visto por Josué en RJ-09; PR aparte). Medir la capacidad de
  RJ-04 antes y después (`rj04_calibration.sh capacity`). Si mejora, se adopta y RNF-2 se
  recalibra en la spec y en `02_analisis_garantias.md`; el informe entregado no se toca.
- [ ] **R3-09** — **Presupuesto de *hedges*** (F17): solo si el escenario 8 muestra que el *hedge*
  reduce el trabajo útil por encima de la capacidad.
- [ ] **R3-10** — Control de flujo de `AppendEntries` por seguidor tras un rechazo (P6). Es lo
  primero que se recorta.

## 6. Análisis y comparación

- [ ] **R3-11** ★ — [`02_analisis_garantias.md`](fase3_verificacion/02_analisis_garantias.md),
  parte de safety:
  - las afirmaciones A1–A7 con su mecanismo (`archivo:línea`), su evidencia (test o experimento)
    y sus límites observados;
  - las historias permitidas y prohibidas de cada nivel de consistencia y cómo las detecta el
    checker;
  - los invariantes y su test;
  - los puntos únicos de fallo y los supuestos residuales (una máquina, disco compartido,
    configuración estática).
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

1. **Ya**, en paralelo con la entrega: J3-01 → J3-02. R3-01 y J3-03 en cuanto exista el catálogo.
2. La campaña (§4), cada línea en lo suyo. Las ejecuciones son sobre clústeres nuevos y no deben
   solaparse en la misma máquina: una persona ejecuta y la otra escribe.
3. Las mejoras (§5) solo con la evidencia de §4.
4. El análisis y la comparación (§6) con los números finales.
5. La defensa (§7), con al menos una semana de margen antes del examen.
6. El cierre (§8).

| Hito | Criterio |
|---|---|
| H3-1 Infraestructura | Una orden por escenario, registro automático, predicciones versionadas |
| H3-2 Campaña | Los 8 de la campaña mínima y P1–P3 con registro completo |
| H3-3 Análisis | `02` y `03` completos, cada afirmación con su evidencia |
| H3-4 Defensa | Ensayos sorpresa y simulacro hechos por los dos |
