# RJ-12 — Ensayo de Ronald: `netem` solo hacia el clúster

Pieza modificada, de Josué: el inyector (`experiments/faults_native.py`). `netem` gana el
parámetro `scope`: `all` (por defecto, como antes: retrasa todo lo que sale del nodo) o `cluster`
(retrasa todo menos las respuestas de su gateway a los clientes, puerto TCP de origen 8080).
Predicción escrita antes de medir: [`prediction.md`](prediction.md). Guion:
`experiments/rj12_netem_cluster.sh`; resumen por gateway: [`gateways.json`](gateways.json)
(`python -m experiments.rj_analysis gateways`); las dos ejecuciones completas en
`../f2-rj12-netem-all/` y `../f2-rj12-netem-cluster/`.

## Cómo funciona `scope=cluster`

`tc` en `eth0` del nodo, como root dentro del contenedor:
1. raíz `prio` con 3 bandas y un `priomap` que manda **todo** a la tercera;
2. `netem` (el retraso o la pérdida pedidos) colgado de la tercera banda;
3. un filtro `u32` que manda a la primera banda (una FIFO sin retraso) los paquetes con puerto TCP
   de origen 8080: las respuestas del gateway a sus clientes.

Todo cuelga de la misma raíz (`7e57:`) que el `netem` de siempre, así que se quita igual
(`tc qdisc del dev eth0 root`). Las llamadas del gateway a su propio storage van por `lo` y nunca
se retrasan. Un parámetro de `netem` desconocido se rechaza: antes, un `scop=cluster` mal
escrito habría hecho un `netem` normal sin avisar. Tests en `tests/unit/test_faults_native.py`.

## Registro experimental

| Campo | Contenido |
|---|---|
| Escenario | F3 (nodo lento): el de `f2-e2-netem` de J-16, repetido con la configuración de RJ-04 |
| Workload | E2: 2 000 búsquedas `eventual` (k = 10) de 8 clientes del SDK repartidos entre los 5 gateways; 5 000 vectores de dimensión 128; semilla 20261125 |
| Afirmación | G8 (respuesta dentro de 300 + 100 ms y parciales marcados) se cumple con un nodo lento cuando el tramo cliente → gateway está sano; lo que la rompía en J-16 era el propio inyector |
| Predicción | `prediction.md` (P1–P5) |
| Configuración | Compose de 5 nodos, nodo Raft real, S = 8, RF = 5, plazos de RJ-04 (`attempt` 120 ms, sospecha 2 s); clúster nuevo por ejecución |
| Disparo | `netem` de 200 ms en n2 a los 2 s de carga, durante 10 s: `scope=all` en `f2-rj12-netem-all`, `scope=cluster` en `f2-rj12-netem-cluster` |
| Evidencia | Historias del SDK (latencia, gateway, cobertura de cada búsqueda), logs de los gateways (`search.hedge`) y del storage (elecciones), `deadline_check` del runner |

| Gateway | `scope=all`: > 400 ms / p99 / parciales / *hedges* | `scope=cluster`: > 400 ms / p99 / parciales / *hedges* |
|---|---|---|
| n1 | 0 / 176 ms / 0 / 41 | 0 / 164 ms / 0 / 73 |
| **n2** (el lento) | **23** / **504 ms** / 5 / 288 | **0** / **303 ms** / 5 / 331 |
| n3 | 0 / 185 ms / 0 / 42 | 0 / 183 ms / 0 / 80 |
| n4 | 0 / 169 ms / 0 / 42 | 0 / 204 ms / 0 / 81 |
| n5 | 0 / 162 ms / 0 / 44 | 0 / 158 ms / 0 / 80 |

En las dos ejecuciones: 0 elecciones y el checker de historias sin violaciones.
`deadline_check`: 23 violaciones (máximo 508 ms) frente a **0** (máximo 304 ms).

| # | Predicción | Resultado |
|---|---|---|
| P1 | `scope=all`: 10–30 búsquedas > 400 ms, todas por el gateway de n2 | ✅ 23, todas por n2 |
| P2 | `scope=cluster`: 0 > 400 ms; p99 por n2 < 300 ms | ✅ 0 > 400 ms; ⚠️ p99 de 303 ms (abajo) |
| P3 | Otros gateways: 0 > 400 ms, p99 como mucho +120 ms | ✅ 0; la subida mayor, n4 con +103 ms |
| P4 | Parciales ≈ 0, 0 elecciones, checker limpio | ⚠️ 5 parciales por n2 en cada ejecución (2–3 % de las suyas); ✅ 0 elecciones y checker limpio |
| P5 | *Hedges* concentrados en el gateway de n2 | ✅ 288 y 331 frente a 41–81 en los demás |

**Conclusión.** El mecanismo es el predicho: el retraso del tramo de vuelta al cliente era lo que
llevaba las búsquedas de n2 por encima de 400 ms. Con ese tramo sano, G8 se cumple también con un
nodo lento, y el sistema lo absorbe con el *hedge* y la sospecha: el gateway del nodo lento acaba
leyendo de su réplica local. Lo que la predicción no vio: con la primera llamada a una réplica
remota (+200 ms) y el *hedge* lanzado a los 120 ms hacia otra remota, el *hedge* no puede volver
antes de 120 + 200 = 320 ms. Si la primera no llega a tiempo, el shard queda fuera al vencer el
plazo de 300 ms: parcial **marcado** (G8), no una violación. De ahí los 5 parciales y el p99 de
303 ms, el propio plazo.

**Incertidumbre.** Una ejecución por variante; el reparto de qué réplica pide primero cada gateway
(la rotación) cambia de una ejecución a otra. Desde aquí, la campaña de la Fase 3 usa
`scope=cluster` para F3/F4 (nodo lento o con pérdida), y `scope=all` cuando se quiera un nodo
lento también para sus clientes.
