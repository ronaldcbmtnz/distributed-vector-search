# Referencias y avisos de terceros

## Trabajos en los que se apoya el diseño

- **Raft.** D. Ongaro y J. Ousterhout. *In Search of an Understandable Consensus Algorithm*.
  USENIX Annual Technical Conference (ATC '14), 2014, pp. 305–319. Es la base de §3.4; las
  "Figuras 2 y 8 del artículo" que citan §3.4 y §4 son las de este trabajo.
- **Pre-voto, *check quorum* y ReadIndex.** D. Ongaro. *Consensus: Bridging Theory and
  Practice*. Tesis doctoral, Stanford University, 2014. De ahí salen las tres extensiones de Raft
  que usa el núcleo: el pre-voto y el *check quorum* (D05) y ReadIndex (D08).
- **Peticiones de respaldo (*hedge*).** J. Dean y L. A. Barroso. *The Tail at Scale*.
  Communications of the ACM 56(2), 2013, pp. 74–80. Es la idea de D09: repetir en otra réplica
  un intento que tarda más que el percentil esperado.
- **Sincronización de relojes por ida y vuelta.** F. Cristian. *Probabilistic clock
  synchronization*. Distributed Computing 3(3), 1989, pp. 146–158. Es el método con el que §5.3
  pone en un solo reloj al cliente y a los nodos.

## Sistemas citados como comparación

Faiss (Meta, licencia MIT), Milvus (LF AI & Data Foundation, Apache 2.0) y Weaviate (Weaviate
B.V., BSD-3-Clause) aparecen como referencias de diseño en la introducción y en el registro de
decisiones. No son dependencias del proyecto y no se usa su código. Ray (Anyscale, Apache 2.0)
es el runtime de la Fase 1; la Fase 2, que describe este informe, no lo usa: la imagen nativa
falla al construirse si `ray` se puede importar.

## Software de terceros que usa la Fase 2

Se usa sin modificar, como bibliotecas o herramientas:
- **Bibliotecas:** Python 3.12 (PSF), NumPy (BSD), gRPC para Python (`grpcio`, Apache 2.0),
  Protocol Buffers (`protobuf`, BSD-3-Clause), FastAPI (MIT), Uvicorn (BSD-3-Clause), Pydantic
  (MIT), PyYAML (MIT) y HTTPX (BSD-3-Clause).
- **Pruebas:** pytest (MIT) e Hypothesis (MPL 2.0).
- **Despliegue:** Docker Engine y Docker Compose (Apache 2.0). La imagen parte de
  `python:3.12-slim` (Debian) e instala `iproute2`, `iptables` y `procps` (GPL), que solo usan los
  ganchos de fallos; se ejecutan como programas aparte. En Windows, Docker Desktop se usó solo
  como entorno de desarrollo y de medición.

Las versiones exactas y las licencias declaradas están en el README del repositorio (sección
"Uso de IA, terceros y licencias") y en `deploy/native/constraints-image.txt`. Los nombres y
marcas pertenecen a sus titulares. El proyecto es independiente y no está afiliado, patrocinado
ni respaldado por ellos.

## Uso de herramientas de IA

Declarado en [`ai_use.yaml`](../../ai_use.yaml): herramientas, actividades en las que se usaron y
cómo se verificó lo que produjeron. Cada integrante es responsable de entender, probar y poder
modificar todo lo entregado, incluida la parte asistida.
