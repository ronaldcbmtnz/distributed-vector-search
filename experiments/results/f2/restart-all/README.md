# Reinicio de los 5 nodos bajo búsquedas: ninguna respuesta incompleta sin marcar

| Campo | Contenido |
|---|---|
| Escenario | `docker kill` de los 5 nodos a la vez y `docker start` 2 s después, tres veces (`experiments/cluster_restart.py`; paso `restart` de `experiments/phase2_final.sh`) |
| Workload | 20 000 vectores cargados antes; después no se escribe nada. Un cliente por gateway repite la misma búsqueda `eventual`, cuya respuesta correcta no cambia |
| Afirmación | Una réplica que reinicia no sirve lecturas hasta ponerse al día (informe §3.5): si falta algo, la respuesta lo dice (`partial: true`) o es un 503 |
| Observado antes | La revisión previa a la entrega encontró que no se cumplía ([`../f2-restart-all-before/run.json`](../f2-restart-all-before/run.json)): 17 respuestas con `partial: false` y `coverage: 1.0` a las que les faltaban datos, en una ventana de ~0,1 s por reinicio, y 96 de 120 réplicas «listas» antes de aplicar su propio log |
| Predicción | Escrita antes de medir el arreglo: **0** respuestas incompletas sin marcar y **0** réplicas listas antes de tiempo, en los tres reinicios. Se refuta con un solo caso |

## Resultado

Tanda final (commit `5ee6115`, [`../f2-restart-all/run.json`](../f2-restart-all/run.json)), en la misma máquina y
con el mismo guion:

| | Antes | Después |
|---|---:|---:|
| Respuestas con `partial: false` a las que les faltaban datos | 17 (6, 7 y 4) | **0** (0, 0 y 0) |
| Réplicas listas antes de aplicar su propio log | 96 de 120 | **0 de 120** |
| Respuestas completas y correctas | 3 454 | 3 370 |
| Parciales marcados | 390 | 395 |
| Errores (503, o el gateway aún sin arrancar) | 483 | 517 |

**Conclusión:** se cumple la predicción. Lo que antes salía como completo sale ahora marcado o como 503.
**Incertidumbre:** tres reinicios de un solo tamaño (20 000 vectores), y el cliente solo ve lo que preguntan 5
lectores cada ~10 ms; el recuento de réplicas, que sale de los logs, no depende de eso.

**Causa.** Un seguidor que arranca quedaba listo al aplicar el índice confirmado del primer líder que oía.
Un líder que también acaba de arrancar no sabe qué hay confirmado hasta que compromete la no-op de su
término, y mientras tanto anuncia un 0: el seguidor se daba por al día con el estado vacío. Podía ocurrir
también con dos fallos, si el líder caído volvía a ganar la elección
(`tests/unit/native/node/test_replica_reads.py::test_two_restarted_replicas_wait_even_if_the_old_leader_wins_again`).
Nunca afectó a las escrituras confirmadas, a `read_your_writes` ni a `strong`, que comprueban su
posición; y no se dio en ninguno de los 304 reinicios de réplica de la evidencia archivada hasta entonces.

**Arreglo.** Para quedar lista, la réplica tiene que haber aplicado además una entrada del término de ese
líder (`src/dvs/native/replica.py`, `_update_ready`).

**Sobre la medida de antes.** Es el código de `src/` del commit `627a816`, sin cambios; lo único que faltaba
por commitear en el árbol eran este guion y su test.
