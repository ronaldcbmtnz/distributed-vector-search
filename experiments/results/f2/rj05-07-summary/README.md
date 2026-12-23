# RJ-05, RJ-06 y RJ-07 — Dos fallos, recuperación y partición (Compose con el nodo real)

Doce ejecuciones de `experiments/runner_native.py`, cada una sobre un clúster nuevo con volúmenes
vacíos, lanzadas con `experiments/rj05_07.sh` (~35 min) y resumidas con
`experiments/rj_analysis.py` (`pairs.md`/`pairs.json`, `recovery.json`, `partition.json`). Cada
ejecución tiene su carpeta en `experiments/results/f2/f2-rj0*` (`report.md`, `run.json`, historias
y logs). Configuración: imagen `Dockerfile.offline`, S = 8, RF = 5, **tiempos calibrados en RJ-04**
(`deploy/native/config.native.yaml`; `experiments/results/f2/rj04-calibration/`) y el código final
de la Fase 2 (IP fijas y `/etc/hosts` en el Compose; ReadIndex en los latidos), una sola máquina
de 16 núcleos para los 5 nodos y los clientes.

Historia de esta evidencia: las 12 ejecuciones se hicieron por primera vez antes de RJ-04 y se
repitieron tres veces, siempre completas: tras activar keepalive HTTP/2 en los canales gRPC
(resúmenes `*-before-keepalive.json`), con la configuración calibrada de RJ-04 (`*-before-rj04.*`)
y con el código final, tras la revisión de la fase (`experiments/phase2_final.sh`; la tanda
anterior queda como `*-before-review.*`). Lo que sigue es la tanda final.

## Anfitrión: paradas por interrupciones ACPI

En la primera pasada de la tanda final (commit `577212c`), las ejecuciones de entre las 09:06 y las
09:35 tuvieron paradas de **todo el clúster a la vez**:
- en A, B, C, D y E (dos nodos), búsquedas con cobertura 0 a la vez por los 5 gateways y los 4
  clientes, cada ~6 s, también fuera de la ventana del fallo; en E, un failover de 4,1 s;
- en F (storage + nodo) y en las dos de RJ-06, ráfagas de renuncias y elecciones en todos los
  shards durante la carga inicial, antes del fallo.

Ninguna rompió la seguridad (0 violaciones y 0 perdidas en todas), pero sus tiempos no son del
sistema. Causa: el controlador embebido del portátil genera ~63–66 interrupciones ACPI (SCI) por
segundo por la GPE 0x17, también en reposo (`/sys/firmware/acpi/interrupts/`). El contador del
kernel de `workqueue: acpi_os_execute_deferred hogged CPU for >10000us` pasó de 4 (09:07:09) a 35
(09:10:39) —al final, un aviso cada ~6,8 s, el periodo de las paradas— y a 67 (09:29:24). El último
parcial de E (dos nodos) es de las 09:10:39,8 y un `hrtimer: interrupt took 340700 ns` a las
09:06:49 coincide con la primera parada de A. El mecanismo exacto no se demostró.

Las 8 ejecuciones afectadas se repitieron tras una ejecución de calentamiento, con el mismo código
(los commits `212347b` y `f70c4f4` solo añaden evidencia), registrando en cada una el ritmo de SCI
y los avisos del kernel ([`host-stall-rerun.jsonl`](host-stall-rerun.jsonl)): 62–65 SCI/s, 0
avisos, ninguna parada y ninguna elección antes del fallo. Las afectadas quedan resumidas en
`pairs-host-stall.*` y `recovery-host-stall.json`. El resto de la tanda se acepta porque no tiene
la firma de la parada: ningún parcial con cobertura 0 por todos los gateways, ningún segundo sin
operaciones y ninguna elección más que las de los shards que perdieron su líder.

## RJ-05 — Un par de fallos por clase (informe §5.2)

| Campo | Contenido |
|---|---|
| Workload | E1 mixto: 8 clientes del SDK (4 buscan, 4 escriben) repartidos entre los 5 gateways con failover, 5 000 vectores, 2 000 operaciones de cada tipo; una sonda de escritura por shard cada 0,2 s |
| Afirmación | Con 2 componentes caídos cualesquiera, las búsquedas siguen con cobertura completa (REQ-7.1), las escrituras vuelven tras una ventana acotada `T_FAILOVER` ≤ 10 s (REQ-7.2) y nada confirmado se pierde (REQ-7.3) |
| Predicción | Failover ≈ elección (1–2 s desde el último latido) + sondeo del gateway (≤ 0,5 s) en los shards que pierden su líder, también en la clase E |
| Disparo | Dos fallos a la vez con el inyector de J-14 a los 2 s de carga, 10 s; luego recuperación y espera a un clúster sano |
| Evidencia | Checker de historias (G1–G7) con lectura `strong` final de cada id escrito, `durability_check`, failover por shard medido con la sonda, logs de Raft |

Resultado (`pairs.md`): **0 violaciones y 0 escrituras confirmadas perdidas en las 8**, y **todas las
búsquedas de la ventana con cobertura completa** (de 646 a 933 por ejecución, 0 parciales). Las
escrituras no confirmadas son 503 de la ventana de elección (reintentables; el checker las trata
como "pudo aplicarse") y aparecen solo cuando cae algún líder. En las 8, las elecciones son
exactamente una ronda por shard que perdió su líder, además de las del arranque: ninguna de más.

| Clase | Pares | Shards sin líder | Failover de esos shards | Resto de shards |
|---|---|---|---|---|
| A. 2 gateways | `proc-kill` de los gateways de n2 y n4 | 0 | — | 0,09 s |
| B. gateway + storage | storage del líder de s1 (n1) + gateway de un seguidor de s1 (n2) | 4 | 1,5 s | 0,23 s |
| C. 2 storage sin líderes | storage de n3 y n4 (no lideraban nada) | 0 | — | 0,11 s |
| D. 2 storage con líderes | storage del líder (n5) y de un seguidor (n1) de s0 | 3 | 1,8 s | 0,15 s |
| E. 2 nodos | `docker kill` de n1 y n2; del líder (n5) y de un seguidor (n1) de s0 | 5 y 6 | 1,9 s y 2,0 s | 0,23 y 0,22 s |
| F. proceso + otro nodo | gateway de n1 + nodo n3; storage del líder de s1 (n1) + nodo de un seguidor (n2) | 1 y 7 | 0,9 s y 1,3 s | 0,27 y 0,19 s |

La clase E ya no tarda el doble que la D: antes de RJ-04 el gateway aprendía el líder nuevo con
el sondeo (1 s) y además usaba una copia del mapa de shards con caducidad de 2 s
(`map_cache_ttl`), así que seguía escribiendo al líder muerto hasta ~3,7 s. Con el sondeo cada
0,5 s y sin copia, el failover de E es la elección más medio segundo como mucho. El mismo par de
E (nodos del líder y de un seguidor de s0) se repitió 3 veces más en la evidencia de la revisión
(`f2-review-e-1..3`, [`../review-final/README.md`](../review-final/README.md)): 1,5–1,8 s.

## RJ-06 — Recuperación con 100 000 vectores (RNF-6)

| Campo | Contenido |
|---|---|
| Workload | E1 con 100 000 vectores cargados (unas 100 300 entradas de log por nodo), 4 clientes |
| Disparo | A los 5 s, `docker kill` del nodo que lideraba s0 durante 30 s (se pierde 30 s de escrituras); y, aparte, `kill -9` de su proceso storage (lo relanza el supervisor) |
| Afirmación | El componente vuelve solo, se pone al día y queda listo (REQ-7.4); nada confirmado se pierde |

| Ejecución | Entradas leídas del disco | Lectura del log | Réplicas listas (la más lenta) | Listo tras recuperar (runner) | Al final |
|---|---|---|---|---|---|
| `f2-rj06-node-kill` | 100 311 | 0,31 s | 8 de 8 en 2,5 s | 3,8 s (incluye `docker start`) | al día; checker 0 violaciones, 0 perdidas |
| `f2-rj06-proc-kill` | 100 331 | 0,30 s | 8 de 8 en 2,2 s | 0,2 s (el supervisor lo relanzó a los 1,1 s del `kill -9`) | al día; checker 0 violaciones, 0 perdidas |

Las búsquedas parciales de estas ejecuciones (21 % y 18 %, también antes del fallo) son la
saturación conocida del índice exacto con 100 000 vectores y 4 clientes (RJ-04: la capacidad sin
parciales es ~27 búsquedas/s), no efecto del fallo. Ninguna búsqueda superó el plazo de G8
(300 + 100 ms).

## RJ-07 — Partición 2|3, heal y líder zombi

| Campo | Contenido |
|---|---|
| Disparo | `partition:n1,n2\|n3,n4,n5` (A) y `partition:n4,n5\|n1,n2,n3` (B), iptables `DROP` en los dos sentidos, 15 s |
| Sonda | Durante la partición, `experiments/partition_probe.py` lee **por un gateway de la minoría** sin failover: `get` `strong` y `eventual` de los ids de la sonda de escritura y búsquedas `eventual` |
| Afirmación | La minoría no confirma nada (REQ-7.6) y sigue sirviendo `eventual` (C4-2); el líder aislado renuncia solo (C3-2) y nunca sirve una lectura `strong` atrasada (G7); al reparar, sus entradas sin confirmar se truncan y ninguna réplica aislada provoca una elección (C3-1) |

| Comprobación | A | B |
|---|---|---|
| Líderes aislados en la minoría | 3 shards | 3 shards |
| Renuncia por `check_quorum` | los 3, a 1,0–1,4 s | los 3, a 1,3–1,4 s |
| Líder nuevo en la mayoría (término 2) | a 0,9–1,3 s | a 0,8–1,4 s |
| Confirmaciones en la minoría | 0 | 0 |
| Elecciones de la minoría (solo pre-votos) | 0 (156 pre-votos) | 0 (153 pre-votos) |
| `strong` por la minoría | 160 de 160 → 503 | 152 de 152 → 503 |
| `eventual` por la minoría | 160 de 160 respondidas | 152 de 152 respondidas |
| Búsquedas por gateways de la minoría | 415 de 415 completas | 410 de 410 completas |
| Búsquedas de la carga (8 clientes) con parcial marcado | 7 de 2 000, en el primer medio segundo del corte | 7 de 2 000, ídem |
| Truncados tras el heal | 2, en < 0,6 s | 6, en < 0,7 s |
| Elecciones tras el heal | 0 | 0 |
| Checker / perdidas | 0 violaciones / 0 | 0 violaciones / 0 |
| Failover visto por el cliente | 1,8 s | 1,9 s |

En las dos, `confirmed_by_minority_before_heal` = 0: ningún nodo de la minoría registró
`write.committed` mientras duró la partición.

Los 7 parciales de cada partición (también 7 y 7 en la tanda anterior) llegan entre −0,2 s y
+0,5 s del corte, por los 5 gateways, con cobertura 0 y los 8 shards `unreachable` al vencer el
plazo de 300 ms. Causa: el turno de réplicas de una búsqueda avanza a la vez en todos los shards
(`read_order` en `src/dvs/coordinator/routing.py`), así que todos empiezan por el mismo nodo y el
*hedge* va al siguiente; si son justo los dos de la minoría (n1 y n2, o n4 y n5) y el gateway aún
no sospecha de ellos, ningún shard responde a tiempo. Después, la sospecha local los aparta.
Repartir el turno entre shards (J3-08) no los quitaría: cambiaría pocas búsquedas con cobertura 0 por
más búsquedas a las que les falta un shard o dos. Los quita un segundo *hedge* (`docs/PLAN_FASE3.md`, J3-08).

## Antes y después

| Medida | Antes del keepalive | Antes de RJ-04 | Antes de la revisión | Final |
|---|---|---|---|---|
| Failover de los shards sin líder, clase E | — | 3,5–3,7 s | 1,6–1,9 s | **1,9–2,0 s** (1,5–1,8 s en las 3 de la revisión) |
| Failover visto por el cliente en la partición | 6,9 / 7,5 s | 3,4 / 2,8 s | 1,8 / 2,0 s | **1,8 / 1,9 s** |
| Último truncado tras el heal (A) | +11,1 s | +0,6 s | +0,4 s | +0,6 s |
| Búsquedas por la minoría con cobertura completa | 678 de 719 | 845 de 845 | 826 de 826 | 825 de 825 |
| Nodo de RJ-06 listo tras recuperar | 11,9 s | 3,3 s | 3,2 s | 3,8 s |
| Nodo de F (gateway + nodo) listo tras recuperar | — | — | 6,8 s | **1,9 s** |
| Escrituras no confirmadas en la ventana, clase E | — | 115 y 119 | 38 y 31 | 40 y 42 |
| Ejecuciones de RJ-05 con alguna elección de más | — | 2 de 8 | 0 de 8 | 0 de 8 |

El keepalive se explica en `docs/PLAN_FASE2.md` (RJ-07): la conexión TCP sobrevivía a la
partición con `DROP` y TCP retransmitía tarde (`raft.peer_recovered` 11 s después del heal). Los
6,8 s de F antes de la revisión eran la resolución de nombres de un nodo que vuelve: con el DNS de
Docker, un canal gRPC tardaba segundos en ver de nuevo al nodo; con IP fijas y `/etc/hosts`, el
nodo se ve en cuanto arranca ([`../review-h2-reconnect/README.md`](../review-h2-reconnect/README.md)).
El resto de diferencias entre las dos últimas columnas (±0,3 s en el failover, ±0,6 s en el nodo de
RJ-06) son del tamaño de la variación entre ejecuciones: el plazo de elección es aleatorio en
[1, 2) s y el reparto de líderes cambia en cada clúster.

## Incertidumbre restante

- Una ejecución por par (dos en E y F; el par de E, cinco veces contando las de la revisión); los
  tiempos dependen de qué réplica agota antes su temporizador y del reparto de líderes, que Raft
  no equilibra.
- Los 5 nodos y los clientes comparten una máquina, y su firmware puede congelarla (sección del
  anfitrión): una parada así se reconoce por los parciales con cobertura 0 en todos los gateways a
  la vez y se descarta la ejecución.
- El failover se cuenta desde que el inyector registra el fallo aplicado (`fault_applied`), cuando
  `docker kill` devuelve el control, hasta ~0,2 s después de la muerte real: por eso el shard de F
  (gateway + nodo) vuelve a 0,87 s, aunque su pre-voto llegó ~1,0 s después del último latido del
  líder muerto.
- La clase P se probó con dos particiones 2|3 concretas; particiones asimétricas o en varias
  piezas no se ejecutaron (el inyector las admite).
