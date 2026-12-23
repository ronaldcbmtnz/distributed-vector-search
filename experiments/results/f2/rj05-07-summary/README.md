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
repitieron cuatro veces, siempre completas: tras activar keepalive HTTP/2 en los canales gRPC
(resúmenes `*-before-keepalive.json`), con la configuración calibrada de RJ-04 (`*-before-rj04.*`),
tras la revisión de la fase (`*-before-review.*` es la tanda anterior a ella) y, por último, tras el
arreglo de la réplica que se daba por lista antes de tiempo
([`../restart-all/README.md`](../restart-all/README.md); la tanda anterior queda como
`*-before-ready.*`). Lo que sigue es la **tanda final** (`experiments/phase2_final.sh`, commit
`5ee6115`, los `run.json` limpios).

**Anfitrión en la tanda final:** 1–3 interrupciones ACPI por segundo, 0 avisos del kernel
([`host-final.jsonl`](host-final.jsonl), con una muestra cada 10 s en
[`host-final-sci.jsonl`](host-final-sci.jsonl)) y ninguna ejecución con la firma de las paradas que se
describe a continuación. No se repitió ninguna.

## Anfitrión: paradas por interrupciones ACPI en la tanda anterior

En la primera pasada de la tanda anterior (commit `577212c`), las ejecuciones de entre las 09:06 y las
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
búsquedas de la ventana con cobertura completa** (de 634 a 936 por ejecución, 0 parciales). Las
escrituras no confirmadas son 503 de la ventana de elección (reintentables; el checker las trata
como "pudo aplicarse") y aparecen solo cuando cae algún líder. En 7 de las 8, las elecciones son
exactamente una ronda por shard que perdió su líder, además de las del arranque. En la de dos nodos
(E), el shard s2 necesitó dos: con 3 de 5 vivos, n3 y n4 se presentaron en el término 2 con 4 ms de
diferencia, cada uno se votó a sí mismo y ninguno reunió los tres votos; n4 ganó en el término 3, a 2,70 s.
Es un voto dividido, el único en los 66 shards que perdieron su líder en toda la tanda.

| Clase | Pares | Shards sin líder | Failover de esos shards | Resto de shards |
|---|---|---|---|---|
| A. 2 gateways | `proc-kill` de los gateways de n2 y n4 | 0 | — | 0,16 s |
| B. gateway + storage | storage del líder de s1 (n4) + gateway de un seguidor de s1 (n1) | 2 | 1,1 s | 0,14 s |
| C. 2 storage sin líderes | storage de n3 y n5 (no lideraban nada) | 0 | — | 0,14 s |
| D. 2 storage con líderes | storage del líder (n1) y de un seguidor (n2) de s0 | 4 | 1,4 s | 0,23 s |
| E. 2 nodos | `docker kill` de n1 y n2; del líder (n3) y de un seguidor (n1) de s0 | 5 y 5 | 2,7 s (voto dividido) y 1,4 s | 0,33 y 0,28 s |
| F. proceso + otro nodo | gateway de n1 + nodo n3; storage del líder de s1 (n1) + nodo de un seguidor (n2) | 2 y 3 | 1,7 s y 1,5 s | 0,24 y 0,23 s |

La clase E ya no tarda el doble que la D: antes de RJ-04 el gateway aprendía el líder nuevo con
el sondeo (1 s) y además usaba una copia del mapa de shards con caducidad de 2 s
(`map_cache_ttl`), así que seguía escribiendo al líder muerto hasta ~3,7 s. Con el sondeo cada
0,5 s y sin copia, el failover de E es la elección más medio segundo como mucho. El mismo par de
E (nodos del líder y de un seguidor de s0) se repitió 3 veces más en la evidencia de la revisión
(`f2-review-e-1..3`, [`../review-final/README.md`](../review-final/README.md)): 1,1–1,8 s.

## RJ-06 — Recuperación con 100 000 vectores (RNF-6)

| Campo | Contenido |
|---|---|
| Workload | E1 con 100 000 vectores cargados (unas 100 300 entradas de log por nodo), 4 clientes |
| Disparo | A los 5 s, `docker kill` del nodo que lideraba s0 durante 30 s (se pierde 30 s de escrituras); y, aparte, `kill -9` de su proceso storage (lo relanza el supervisor) |
| Afirmación | El componente vuelve solo, se pone al día y queda listo (REQ-7.4); nada confirmado se pierde |

| Ejecución | Entradas leídas del disco | Lectura del log | Réplicas listas (la más lenta) | Listo tras recuperar (runner) | Al final |
|---|---|---|---|---|---|
| `f2-rj06-node-kill` | 100 278 | 0,35 s | 8 de 8 en 2,4 s | 3,4 s (incluye `docker start`) | al día; checker 0 violaciones, 0 perdidas |
| `f2-rj06-proc-kill` | 100 305 | 0,32 s | 8 de 8 en 2,4 s | 0,3 s (el supervisor lo relanzó a los 1,1 s del `kill -9`) | al día; checker 0 violaciones, 0 perdidas |

Las búsquedas parciales de estas ejecuciones (21 % y 25 %, también antes del fallo) son la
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
| Líderes aislados en la minoría | 6 shards | 4 shards |
| Renuncia por `check_quorum` | los 6, a 0,8–1,1 s | los 4, a 1,0–1,3 s |
| Líder nuevo en la mayoría (término 2) | a 0,8–1,3 s | a 0,8–1,1 s |
| Confirmaciones en la minoría | 0 | 0 |
| Elecciones de la minoría (solo pre-votos) | 0 (153 pre-votos) | 0 (156 pre-votos) |
| `strong` por la minoría | 152 de 152 → 503 | 152 de 152 → 503 |
| `eventual` por la minoría | 152 de 152 respondidas | 152 de 152 respondidas |
| Búsquedas por gateways de la minoría | 410 de 410 completas | 391 de 391 completas |
| Búsquedas de la carga (8 clientes) con parcial marcado | 7 de 2 000, en el primer medio segundo del corte | 7 de 2 000, ídem |
| Truncados tras el heal | 4, en < 0,9 s | 1, en < 0,4 s |
| Elecciones tras el heal | 0 | 0 |
| Checker / perdidas | 0 violaciones / 0 | 0 violaciones / 0 |
| Failover visto por el cliente | 1,9 s | 1,9 s |

En las dos, `confirmed_by_minority_before_heal` = 0: ningún nodo de la minoría registró
`write.committed` mientras duró la partición.

Los 7 parciales de cada partición (también 7 y 7 en las tandas anteriores) llegan entre −0,2 s y
+0,5 s del corte, por los 5 gateways, con cobertura 0 y los 8 shards `unreachable` al vencer el
plazo de 300 ms. Causa: el turno de réplicas de una búsqueda avanza a la vez en todos los shards
(`read_order` en `src/dvs/coordinator/routing.py`), así que todos empiezan por el mismo nodo y el
*hedge* va al siguiente; si son justo los dos de la minoría (n1 y n2, o n4 y n5) y el gateway aún
no sospecha de ellos, ningún shard responde a tiempo. Después, la sospecha local los aparta.
Repartir el turno entre shards (J3-08) no los quitaría: cambiaría pocas búsquedas con cobertura 0 por
más búsquedas a las que les falta un shard o dos. Los quita un segundo *hedge* (`docs/PLAN_FASE3.md`, J3-08).

## Antes y después

| Medida | Antes del keepalive | Antes de RJ-04 | Antes de la revisión | Tras la revisión | Final |
|---|---|---|---|---|---|
| Failover de los shards sin líder, clase E | — | 3,5–3,7 s | 1,6–1,9 s | 1,9–2,0 s | **1,4 y 2,7 s** (voto dividido); 1,1–1,8 s en las 3 de la revisión |
| Failover visto por el cliente en la partición | 6,9 / 7,5 s | 3,4 / 2,8 s | 1,8 / 2,0 s | 1,8 / 1,9 s | **1,9 / 1,9 s** |
| Último truncado tras el heal (A) | +11,1 s | +0,6 s | +0,4 s | +0,6 s | +0,8 s |
| Búsquedas por la minoría con cobertura completa | 678 de 719 | 845 de 845 | 826 de 826 | 825 de 825 | 801 de 801 |
| Nodo de RJ-06 listo tras recuperar | 11,9 s | 3,3 s | 3,2 s | 3,8 s | 3,4 s |
| Nodo de F (gateway + nodo) listo tras recuperar | — | — | 6,8 s | 1,9 s | **1,8 s** |
| Escrituras no confirmadas en la ventana, clase E | — | 115 y 119 | 38 y 31 | 40 y 42 | 42 y 35 |
| Ejecuciones de RJ-05 con alguna elección de más | — | 2 de 8 | 0 de 8 | 0 de 8 | 1 de 8 (el voto dividido) |

El keepalive se explica en `docs/PLAN_FASE2.md` (RJ-07): la conexión TCP sobrevivía a la
partición con `DROP` y TCP retransmitía tarde (`raft.peer_recovered` 11 s después del heal). Los
6,8 s de F antes de la revisión eran la resolución de nombres de un nodo que vuelve: con el DNS de
Docker, un canal gRPC tardaba segundos en ver de nuevo al nodo; con IP fijas y `/etc/hosts`, el
nodo se ve en cuanto arranca ([`../review-h2-reconnect/README.md`](../review-h2-reconnect/README.md)).
El resto de diferencias entre las tres últimas columnas (±0,3 s en el failover sin voto dividido, ±0,6 s
en el nodo de RJ-06) son del tamaño de la variación entre ejecuciones: el plazo de elección es aleatorio en
[1, 2) s y el reparto de líderes cambia en cada clúster.

## Incertidumbre restante

- Una ejecución por par (dos en E y F; el par de E, cinco veces contando las de la revisión); los
  tiempos dependen de qué réplica agota antes su temporizador y del reparto de líderes, que Raft
  no equilibra.
- Los 5 nodos y los clientes comparten una máquina, y su firmware puede congelarla (sección del
  anfitrión): una parada así se reconoce por los parciales con cobertura 0 en todos los gateways a
  la vez y se descarta la ejecución.
- El failover se cuenta desde que el inyector registra el fallo aplicado (`fault_applied`), cuando
  `docker kill` devuelve el control, hasta ~0,2 s después de la muerte real: por eso algunos shards
  de la clase E vuelven a escribir a 0,9 s, menos que el plazo mínimo de elección (1 s).
- La clase P se probó con dos particiones 2|3 concretas; particiones asimétricas o en varias
  piezas no se ejecutaron (el inyector las admite).
