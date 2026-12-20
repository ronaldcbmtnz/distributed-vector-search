| Clase | Ejecución | Fallos | Shards sin líder | Failover (s): sin líder / resto | Búsquedas en la ventana: completas / parciales (cobertura mín.) | Escrituras en la ventana: confirmadas / no | Checker | Perdidas | Listo tras recuperar (s) |
|---|---|---|---|---|---|---|---|---|---|
| A | `f2-rj05-a-two-gateways` | proc-kill:n2/gateway, proc-kill:n4/gateway | 0 | None / 0.102 | 850 / 0 (1.0) | 1976 / 0 | 0 violaciones | 0 | None |
| B | `f2-rj05-b-gateway-storage` | proc-kill:n3/storage, proc-kill:n1/gateway | 2 | 1.268 / 0.215 | 618 / 23 (0.0) | 1197 / 17 | 0 violaciones | 0 | 1.043 |
| C | `f2-rj05-c-two-follower-storages` | proc-kill:n2/storage, proc-kill:n3/storage | 0 | None / 0.235 | 684 / 8 (0.0) | 1405 / 0 | 0 violaciones | 0 | 0.126 |
| D | `f2-rj05-d-leader-follower-storages` | proc-kill:n5/storage, proc-kill:n1/storage | 6 | 1.561 / 0.199 | 890 / 0 (1.0) | 1612 / 37 | 0 violaciones | 0 | 0.137 |
| E | `f2-rj05-e-leader-follower-nodes` | node-kill:n5, node-kill:n1 | 6 | 2.032 / 0.221 | 708 / 0 (1.0) | 962 / 42 | 0 violaciones | 0 | 2.233 |
| E | `f2-rj05-e-two-nodes` | node-kill:n1, node-kill:n2 | 5 | 4.103 / 0.396 | 458 / 24 (0.0) | 781 / 44 | 0 violaciones | 0 | 3.997 |
| F | `f2-rj05-f-gateway-node` | proc-kill:n1/gateway, node-kill:n3 | 1 | 0.873 / 0.272 | 794 / 0 (1.0) | 1985 / 10 | 0 violaciones | 0 | 1.876 |
| F | `f2-rj05-f-storage-node` | proc-kill:n3/storage, node-kill:n1 | 4 | 1.745 / 0.246 | 768 / 0 (1.0) | 1671 / 27 | 0 violaciones | 0 | 0.265 |
