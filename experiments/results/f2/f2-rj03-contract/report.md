# RJ-03 — Contrato sin cambios contra la Fase 2 (hito H4)

| Campo | Contenido |
|---|---|
| Afirmación | La suite de contrato de la Fase 1 (`tests/contract/`, sin tocar) pasa contra cada uno de los 5 gateways nativos con el nodo Raft real, incluidos los dos tests `-m faults`: con un shard que no responde, la búsqueda devuelve un parcial marcado y, con `allow_partial=false`, 503 `unavailable` (G8) |
| Configuración | Compose `dvs-f2` con volúmenes nuevos, imagen `Dockerfile.offline`, S = 8, RF = 5, tiempos de producción |
| Fallo | `native-delay:all;ms=500;shards=1;ops=search` con el inyector de J-14: `Admin.InjectDelay` en las 5 réplicas del shard 1 (las búsquedas de ese shard tardan 500 ms, más que el plazo de 50 ms de los tests), mantenido 60 s y retirado con `ClearFaults` |
| Orden | `experiments/rj03_contract.sh`: (1) suite en los 5 gateways sin fallo; (2) con el retardo, `DVS_FAULTS_EXPECT_PARTIAL=1 pytest -m faults` en los 5; (3) suite otra vez tras retirarlo |
| Resultado | (1) 8 verdes y 2 saltados (los `-m faults`, sin fallo preparado) en cada gateway; (2) los 2 `-m faults` verdes en cada gateway; (3) 8 verdes y 2 saltados en cada gateway |
| Evidencia | `before-*.txt`, `faults-*.txt`, `after-*.txt` (salida de pytest por gateway); `search_during_fault.json`: `partial: true`, `coverage: 0.875`, `missing_shards: [{shard: 1, reason: unreachable}]`; `faults.jsonl` |
| Conclusión | Hito H4 cumplido: el contrato observable congelado en la Fase 1 se cumple sin cambios en la Fase 2, también su comportamiento degradado |
| Incertidumbre | El shard "no disponible" es lento, no caído: con 2 nodos caídos de verdad hay cobertura completa (REQ-7.1), así que hace falta un retardo en las 5 réplicas para que falte un shard |

Reproducir: `sg docker -c experiments/rj03_contract.sh` (~2 min).
