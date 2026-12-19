# RJ-12 — Ensayo de Ronald: `netem` solo hacia el clúster (predicción escrita antes de medir)

**Pieza modificada (de Josué):** el inyector de fallos (`experiments/faults_native.py`). El fallo
`netem` gana un parámetro `scope`:
- `scope=all` (por defecto, lo de siempre): `tc netem` en la raíz de `eth0`, así que se retrasa
  **todo** lo que sale del nodo, también las respuestas de su gateway a los clientes;
- `scope=cluster` (nuevo): una cola `prio` en la raíz con `netem` en una de sus bandas y un filtro
  `u32` que manda a una banda sin retraso los paquetes con puerto TCP de origen 8080 (las
  respuestas del gateway). Se retrasa lo que el nodo manda al resto del clúster: consenso,
  respuestas de su storage y llamadas de su gateway a los demás storage.

**Por qué:** en J-16 (`f2-e2-netem`, antes de RJ-04) netem de 200 ms en n2 dio 21 búsquedas por
encima de 300 + 100 ms, todas por el gateway de n2: el retraso caía también en el tramo
cliente → gateway, que G8 supone sano (entrada (3) de RJ-04). Con `scope=cluster` el experimento
de "nodo lento" mide lo que el sistema controla.

**Ejecuciones previstas:** el escenario de `f2-e2-netem` (`experiments/campaign_f2.sh`): runner
nativo, E2 (solo búsquedas `eventual`), 8 clientes del SDK repartidos entre los 5 gateways, 5 000
vectores, `netem` de 200 ms en n2 a los 2 s durante 10 s, clúster nuevo y la configuración de
RJ-04. Dos ejecuciones iguales salvo el parámetro: `f2-rj12-netem-all` (`scope=all`) y
`f2-rj12-netem-cluster` (`scope=cluster`).

**Mecanismo esperado.** El gateway llama a su propio storage por `lo`, no por `eth0`: esas
llamadas no se retrasan. Una llamada que tarda más de `attempt` (120 ms) lanza su *hedge* y deja la
réplica en sospecha 2 s (solo cambia el orden de las réplicas).

| # | Predicción | Por qué |
|---|---|---|
| P1 | Con `scope=all`, **alguna** búsqueda pasa de 400 ms (orden de 10–30, como en J-16), y **todas** por el gateway de n2 | Toda respuesta de ese gateway sale con +200 ms; si además alguna de sus llamadas a otro storage se retrasa (+200 ms en la petición) antes de que la sospecha lo mande a su réplica local, la búsqueda supera 400 ms |
| P2 | Con `scope=cluster`, **0** búsquedas por encima de 400 ms; las que pasan por el gateway de n2 tardan menos de 300 ms en p99 | Su respuesta ya no se retrasa; sus llamadas a otros nodos sí, pero con el *hedge* y la sospecha acaba sirviendo desde su réplica local |
| P3 | En las dos, las búsquedas por los otros 4 gateways no pasan de 400 ms y su p99 sube como mucho ~120 ms sobre la ventana anterior al fallo | Su llamada a una réplica de n2 tarda +200 ms en volver: a los 120 ms se repite en otra réplica, y la sospecha la aparta 2 s |
| P4 | En las dos, parciales ≈ 0, 0 elecciones y 0 violaciones del checker | Con 5 000 vectores las búsquedas son baratas; un latido 200 ms tarde llega igual cada 100 ms, muy por debajo de la elección (1–2 s) |
| P5 | Los *hedges* se concentran en el gateway de n2 con `scope=cluster` (sus llamadas salientes van lentas) | Con `scope=all` también, más los de los otros gateways hacia las réplicas de n2 |

**Qué refutaría la explicación:** violaciones de G8 con `scope=cluster`, o violaciones con
`scope=all` por gateways que no son el de n2.
