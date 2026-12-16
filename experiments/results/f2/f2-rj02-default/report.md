# RJ-02 — Nodo real por defecto en el Compose

- **Escenario:** arranque en frío del Compose `dvs-f2` con volúmenes nuevos y **sin**
  `DVS_STORAGE_IMPL` (el valor por defecto pasa a ser `real`).
- **Afirmación:** sin variables, cada contenedor arranca el nodo Raft real
  (`python -m dvs.native.node`), los 5 gateways quedan sanos y cada shard tiene un líder.
- **Configuración:** imagen `Dockerfile.offline`, `config.native.yaml` (S = 8, RF = 5, tiempos de
  producción), commit `50a640b` más los cambios de RJ-02a.
- **Evidencia:** `status_before.json` (`/v1/admin/status`), `storage_cmdline.txt` (la orden del
  proceso storage de n3), `logs.tar.gz` (`storage.started` con `recovered_entries = 0` en los 5
  nodos y 40 `replica.ready`).
- **Resultado:** 40 de 40 réplicas listas; un líder por shard, todos en el
  término 1: s0→n4, s1→n4, s2→n4, s3→n5, s4→n5, s5→n2, s6→n4, s7→n4. Los 5 `/v1/health`
  dan 200 y `import ray` falla dentro de la imagen.
- **Conclusión:** RJ-02 cumplida. El reparto de líderes no es uniforme (n4 lidera 5 de 8): lo
  decide qué réplica agota antes su temporizador de elección. No afecta a la corrección y es justo
  el caso que RJ-01 aprovecha (matar al nodo con más líderes).
- **Incertidumbre:** una sola ejecución; el reparto cambia de un arranque a otro.
