Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.148 |
| Mueren n1, n5 (SIGKILL) | [0.0, 0.008] |
| Docker termina de desmontar los contenedores (`die`) | [0.806, 1.037] |
| Primera escritura que falla | empezó a 0.051 s: unavailable |
| Pre-voto en s3 | 1.238 |
| Elección en s3 | 1.263 |
| Líder nuevo de s3 | n2 (término 2) a 1.311 s |
| Gateways que aprenden el líder nuevo | n1 20.386 s, n2 1.657 s, n3 1.698 s, n4 1.359 s, n5 19.581 s |
| Primera escritura comprometida en s3 (`write.committed`) | n2, término 2, seq 152, a 1.732 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.014 s / 1.777 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 5.424 s, respondida a 5.455 s |
| Vuelven los contenedores (`start` de Docker) | [16.726, 17.536] |
| Proceso storage arrancado (log leído del disco) | n1: 19.496 s, 186 entradas en 67.6 ms; n5: 18.408 s, 185 entradas en 49.8 ms |
| Todas sus réplicas listas otra vez | 20.148 |

Hueco de escrituras: sonda 1.791 s (fallos {'unavailable': 17}); cliente con los 5 gateways 5.603 s.
Escrituras respondidas tras la primera muerte: 102, confirmadas 99, fallidas {'unavailable': 3} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 3, respondidas 3, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 3}, motivos de ausencia {}, errores {}.
