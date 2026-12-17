| Clase | Ejecución | Fallos | Shards sin líder | Failover (s): sin líder / resto | Búsquedas en la ventana: completas / parciales (cobertura mín.) | Escrituras en la ventana: confirmadas / no | Checker | Perdidas | Listo tras recuperar (s) |
|---|---|---|---|---|---|---|---|---|---|
| A | `f2-rj05-a-two-gateways` | proc-kill:n2/gateway, proc-kill:n4/gateway | 0 | None / 0.08 | 859 / 0 (1.0) | 2001 / 0 | 0 violaciones | 0 | None |
| B | `f2-rj05-b-gateway-storage` | proc-kill:n1/storage, proc-kill:n2/gateway | 2 | 1.289 / 0.083 | 869 / 0 (1.0) | 1870 / 18 | 0 violaciones | 0 | 0.129 |
| C | `f2-rj05-c-two-follower-storages` | proc-kill:n2/storage, proc-kill:n3/storage | 0 | None / 0.165 | 909 / 0 (1.0) | 1819 / 0 | 0 violaciones | 0 | 0.123 |
| D | `f2-rj05-d-leader-follower-storages` | proc-kill:n1/storage, proc-kill:n2/storage | 5 | 1.298 / 0.153 | 924 / 0 (1.0) | 1637 / 32 | 0 violaciones | 0 | 0.124 |
| E | `f2-rj05-e-two-nodes` | node-kill:n1, node-kill:n2 | 6 | 3.744 / 0.291 | 678 / 0 (1.0) | 792 / 115 | 0 violaciones | 0 | 7.432 |
| E | `f2-rj05-e-leader-follower-nodes` | node-kill:n3, node-kill:n1 | 7 | 3.538 / 0.242 | 903 / 0 (1.0) | 832 / 119 | 0 violaciones | 0 | 1.763 |
| F | `f2-rj05-f-gateway-node` | proc-kill:n1/gateway, node-kill:n3 | 0 | None / 0.102 | 764 / 0 (1.0) | 1888 / 0 | 0 violaciones | 0 | 1.376 |
| F | `f2-rj05-f-storage-node` | proc-kill:n1/storage, node-kill:n2 | 4 | 1.641 / 0.066 | 833 / 0 (1.0) | 1172 / 32 | 0 violaciones | 0 | 0.216 |
