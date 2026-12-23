# Evidencia final de la revisión de la Fase 2

Cuatro experimentos que pidió la revisión de la fase, además de la repetición de RJ-05…RJ-07
([`../rj05-07-summary/README.md`](../rj05-07-summary/README.md)) y de RJ-09 en Linux
(`../f2-rj09-pair-linux/`, `../f2-rj09-three-linux/`). Todos con `experiments/phase2_final.sh`,
cada uno sobre un clúster nuevo con volúmenes vacíos, con el código final de la fase (commit
`5ee6115`; la tanda anterior, con `577212c`, está en el historial de este fichero) en la máquina Linux de 16 núcleos que aloja los 5 nodos y los clientes. Workload común
salvo en E3: E1 mixto, 8 clientes del SDK (4 buscan, 4 escriben) repartidos entre los 5 gateways,
5 000 vectores, una sonda de escritura por shard cada 0,2 s (plazo de 2,5 s), checker de historias
con lectura `strong` final de cada id; fallo a los 2 s de carga, 10 s. Ninguno de los cuatro tiene
la firma de las paradas del anfitrión descrita en `../rj05-07-summary/README.md`.

## Escenario de la revisión ×3: recuperación como rango

| Campo | Contenido |
|---|---|
| Escenario | Clase E de §5.2: `node-kill` del nodo que lidera s0 y del de un seguidor de s0, 10 s caídos y `docker start` (`f2-review-e-1..3`) |
| Afirmación | Un nodo que vuelve se reincorpora solo y pronto: cada líder vuelve a hablarle en cuanto su storage arranca, y sus réplicas quedan listas |
| Predicción | Fijada al aprobar el arreglo de las IP fijas, antes de medir: reconexión de cada enlace en < ~1,5 s tras arrancar el storage, en las 3 |
| Evidencia | `storage.started` y `raft.peer_recovered` de los logs; `ready_after_recovery` del runner (todas las réplicas de los nodos golpeados listas en `/v1/admin/status`, contado desde que el inyector recupera el fallo); checker |

| Ejecución | Nodos | Shards sin líder | Escrituras de esos shards de nuevo | Enlace más lento | Réplicas listas tras recuperar | Checker |
|---|---|---|---|---|---|---|
| `f2-review-e-1` | n5 y n1 | 4 | 1,39 s | 1,06 s | 1,96 s | 0 violaciones, 0 perdidas |
| `f2-review-e-2` | n3 y n1 | 3 | 1,14 s | 0,88 s | 1,77 s | 0 violaciones, 0 perdidas |
| `f2-review-e-3` | n1 y n2 | 3 | 1,76 s | 0,69 s | 1,61 s | 0 violaciones, 0 perdidas |

Con las dos ejecuciones de la clase E de RJ-05 (el mismo tipo de fallo), cinco en total: enlace más
lento 0,69–1,07 s y réplicas listas 1,6–2,1 s tras recuperar el nodo. Antes del arreglo, el mismo
escenario dio enlaces de hasta 6,2 s y réplicas listas a 7,3 s
([`../review-h2-reconnect/README.md`](../review-h2-reconnect/README.md)). **Conclusión:** se cumple
la predicción; la recuperación ya no depende de la resolución de nombres. **Incertidumbre:** cinco
ejecuciones; el tiempo hasta "listas" incluye ponerse al día con 10 s de escrituras perdidas.

## Pausa de dos nodos (`docker pause`)

| Campo | Contenido |
|---|---|
| Escenario | `node-pause` del nodo que lidera s0 (n3) y del de un seguidor de s0 (n1), 10 s, y `docker unpause` (`f2-pause-pair`) |
| Afirmación | Un nodo congelado (ni muerto ni respondiendo) se comporta como uno caído para la seguridad, pero el cliente solo lo descubre por plazo |
| Predicción | La del ensayo de `proc-pause` de RJ-12, escrita antes de medirlo (`docs/fase3_verificacion/04_preparacion_defensa.md`, §Ensayos), aplicada a dos nodos: una elección por shard que lideraban, líder nuevo a 1–2 s; las escrituras al líder congelado agotan su plazo (504, no 503) y el failover sube por encima del de un `docker kill`; al despertar, el líder viejo se baja por término mayor sin elección; 0 violaciones. Para dos nodos no se escribió una cifra propia antes |
| Evidencia | Logs de Raft (`raft.leader_elected`, `raft.stepped_down`), `write.done` de los gateways, historias de la sonda, checker |

Resultado:
- **Elecciones:** una por cada shard que lideraban los nodos congelados (6), con líder nuevo a
  0,91–1,16 s.
- **Primera escritura confirmada en el término nuevo:** a 2,55–2,75 s en tres shards y a 5,06–5,09 s
  en los otros tres. La sonda solo sabe que un gateway o un líder están congelados cuando vence un
  plazo de 2,5 s (el suyo contra un gateway congelado, o el del gateway esperando al líder
  congelado: 4 respuestas 504 `deadline_exceeded`), y le tocaron uno o dos.
- **Shards que no perdieron su líder:** también pagan esos plazos; la sonda de s3 y s4 esperó 2,5 s en
  el gateway de n1 y luego otros 2,5 s en el de n3. Failover visto por la sonda: hasta 7,8 s en los shards
  sin líder y 2,6 s en el resto. Los 7,8 s son de tres shards cuya escritura en vuelo al congelarse los
  nodos ya había pagado dos plazos (5,1 s): la medida cuenta desde la primera que **empieza** después,
  y a esa le tocó un tercero.
- **Al despertar:** los seis líderes viejos se bajan por término mayor en 0,10 s como mucho, sin
  ninguna elección después.
- **Checker:** 0 violaciones, 0 escrituras confirmadas perdidas (7 817).
- **Clientes de la carga:** tienen un plazo de 10 s, igual a la pausa, y cada uno acabó esperando
  a un gateway congelado (7 en su primer intento; uno tras un 504 de un gateway vivo): los 8 se
  quedaron colgados toda la pausa (p99 de 10,1 s, 4 búsquedas por encima del plazo de G8). Es un efecto de la medida: está fuera de la condición de
  G8 (tramo cliente → gateway sano).

**Conclusión:** se cumple la predicción en el mecanismo. Frente a un `docker kill` (1,1–1,8 s), la
ventana que ve el cliente crece por los plazos que tarda en descartar lo congelado, no por Raft: las
elecciones van igual de rápido. **Incertidumbre:** una ejecución; el failover depende de cuántas
veces le toque a la sonda un componente congelado.

## Pérdida del 5 % en un nodo (F4)

| Campo | Contenido |
|---|---|
| Escenario | `netem:n2;loss_pct=5;scope=cluster`: se pierde el 5 % de lo que sale de n2 hacia el resto del clúster (no las respuestas de su gateway a los clientes), 10 s (`f2-f4-loss5`) |
| Afirmación | La pérdida de mensajes no cambia lo confirmado ni provoca elecciones; TCP y los plazos la absorben |
| Predicción | Cualitativa, sin cifra escrita antes: 0 elecciones, 0 violaciones, búsquedas completas, algo de latencia de cola |
| Evidencia | `report.md` (ventanas antes/durante/después), logs de Raft, checker |

Resultado: 0 elecciones (las 8 del arranque), 0 parciales, 0 búsquedas fuera del plazo de G8 (la
más lenta, 175 ms), recall@10 = 1,0, checker 0 violaciones y 0 perdidas (7 728 escrituras
confirmadas). El p99 de todas las operaciones pasa de 72 ms antes del fallo a 102 ms durante y
vuelve a 77 ms después. **Conclusión:** se cumple la afirmación. **Incertidumbre:** una ejecución,
un nodo y un 5 %; con pérdidas mayores, o en el líder de todos los shards, puede haber elecciones
(campaña de la Fase 3).

## E3 contra la Fase 2 (G3)

| Campo | Contenido |
|---|---|
| Escenario | E3 de la Fase 1 sin cambios contra los 5 gateways nativos: 4 escritores y 4 lectores sobre los mismos ids, el número de versión en el vector y en los metadatos (`f2-e3`) |
| Afirmación | G3: una lectura nunca devuelve el vector de una escritura con los metadatos de otra |
| Predicción | 0 mezclas, como en la Fase 1 (`experiments/results/f1/f1-e3/`) |
| Evidencia | `experiments/e3_checker.py` sobre las 2 000 lecturas |

Resultado: 2 000 lecturas comprobadas, **0 mezclas** y 0 lecturas inválidas; 0 escrituras
confirmadas perdidas (7 016). Hubo una elección más que shards (9): en el primer segundo del
arranque, dos réplicas de s2 se presentaron a la vez en el término 1; no es una elección espuria.
**Conclusión:** G3 se cumple en la Fase 2. **Incertidumbre:** el checker solo ve lo que leen 4
lectores; la garantía se apoya además en el test de la réplica citado en G3.
