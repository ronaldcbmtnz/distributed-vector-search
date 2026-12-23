Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.12 |
| Mueren n5, n4 (SIGKILL) | [0.0, 0.0] |
| Docker termina de desmontar los contenedores (`die`) | [0.15, 0.226] |
| Primera escritura que falla | empezó a 0.123 s: unavailable |
| Pre-voto en s3 | 1.012 |
| Elección en s3 | 1.016 |
| Líder nuevo de s3 | n3 (término 2) a 1.02 s |
| Gateways que aprenden el líder nuevo | n1 1.054 s, n2 1.365 s, n3 1.296 s, n4 16.08 s, n5 16.242 s |
| Primera escritura comprometida en s3 (`write.committed`) | n3, término 2, seq 127, a 1.119 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.061 s / 1.14 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 1.29 s, respondida a 1.34 s |
| Vuelven los contenedores (`start` de Docker) | [15.357, 15.517] |
| Proceso storage arrancado (log leído del disco) | n5: 16.011 s, 161 entradas en 7.3 ms; n4: 15.774 s, 161 entradas en 6.0 ms |
| Todas sus réplicas listas otra vez | 16.885 |

Hueco de escrituras: sonda 1.201 s (fallos {'unavailable': 11}); cliente con los 5 gateways 1.46 s.
Escrituras respondidas tras la primera muerte: 112, confirmadas 108, fallidas {'unavailable': 4} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 4, respondidas 4, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 4}, motivos de ausencia {}, errores {}.
