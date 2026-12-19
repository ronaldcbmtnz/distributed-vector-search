Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.233 |
| Mueren n3, n5, n4 (SIGKILL) | [0.0, 0.006, 0.006] |
| Docker termina de desmontar los contenedores (`die`) | [0.198, 0.279, 0.324] |
| Primera escritura que falla | empezó a 0.252 s: transport_error |
| Pre-voto en s3 | 1.097 |
| Elección en s3 | 17.528 |
| Líder nuevo de s3 | n2 (término 2) a 17.532 s |
| Gateways que aprenden el líder nuevo | n1 17.578 s, n2 17.549 s, n3 17.626 s, n4 17.896 s, n5 18.001 s |
| Primera escritura comprometida en s3 (`write.committed`) | n2, término 2, seq 130, a 17.584 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.094 s / 17.637 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 17.393 s, respondida a 17.604 s |
| Vuelven los contenedores (`start` de Docker) | [15.525, 15.754, 15.997] |
| Proceso storage arrancado (log leído del disco) | n3: 16.803 s, 164 entradas en 12.1 ms; n5: 16.496 s, 164 entradas en 13.8 ms; n4: 16.357 s, 164 entradas en 16.9 ms |
| Todas sus réplicas listas otra vez | 17.738 |

Hueco de escrituras: sonda 17.731 s (fallos {'unavailable': 175}); cliente con los 5 gateways 17.837 s.
Escrituras respondidas tras la primera muerte: 105, confirmadas 39, fallidas {'transport_error': 4, 'unavailable': 62} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 66, respondidas 66, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 66}, motivos de ausencia {}, errores {}.
