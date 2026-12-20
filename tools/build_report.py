"""Join the architecture report into one Markdown document, in the order of the model.

    python -m tools.build_report            # write docs/informe_arquitectura/informe_completo.md
    python -m tools.build_report --check    # exit 1 if that file is out of date

The sections (one file each in docs/informe_arquitectura/) are copied as they are, after a title
page and an index. The output lives in the same folder, so every relative link keeps working.
Edit the sections, never the output: a unit test fails when it is out of date. LF line endings.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "docs" / "informe_arquitectura"
OUTPUT = REPORT_DIR / "informe_completo.md"
SECTIONS = (  # the order of the architecture report model, then the annex and the references
    "01_servicio_y_garantias.md",
    "02_arquitectura_sin_ray.md",
    "03_fichas_componentes.md",
    "04_operacion_extremo_a_extremo.md",
    "05_dos_fallos_y_recuperacion.md",
    "06_registro_decisiones.md",
    "07_referencias_y_terceros.md",
    "08_codigos_internos.md",
)
TITLE = """# Informe de arquitectura: motor distribuido de búsqueda vectorial sin Ray

- **Tema:** P19, motor distribuido de búsqueda vectorial.
- **Equipo:**
  - Ronald Cabrera Martínez, grupo C411.
  - Josué Javier Senarega, grupo C411.
- **Repositorio:** https://github.com/ronaldcbmtnz/distributed-vector-search
- **Entrega:** 2, informe de arquitectura de la Fase 2 (sistema nativo, sin Ray).

> Documento generado con `python -m tools.build_report` a partir de las secciones de
> `docs/informe_arquitectura/`, que son la fuente: los enlaces relativos llevan al código, a los
> tests y a la evidencia de los experimentos (`experiments/results/`) del repositorio.
"""


def slug(heading: str) -> str:
    """The anchor a Markdown renderer like GitHub's gives a heading."""
    text = heading.strip().lstrip("#").strip().lower()
    kept = "".join(c for c in text if c.isalnum() or c in " -_")
    return kept.replace(" ", "-")


def title_of(markdown: str) -> str:
    for line in markdown.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    raise ValueError("a section without a top-level heading")


def build(report_dir: Path = REPORT_DIR) -> str:
    texts = [
        (report_dir / name).read_text(encoding="utf-8").replace("\r\n", "\n") for name in SECTIONS
    ]
    index = "\n".join(f"- [{title_of(t)}](#{slug(title_of(t))})" for t in texts)
    body = "\n\n---\n\n".join(t.strip() + "\n" for t in texts)
    return f"{TITLE}\n## Índice\n\n{index}\n\n---\n\n{body}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--check", action="store_true", help="exit 1 if the output is stale")
    args = parser.parse_args(argv)
    content = build()
    if args.check:
        current = (
            OUTPUT.read_text(encoding="utf-8").replace("\r\n", "\n") if OUTPUT.exists() else ""
        )
        if current != content:
            print(f"{OUTPUT.relative_to(ROOT)} is out of date: run python -m tools.build_report")
            return 1
        return 0
    OUTPUT.write_text(content, encoding="utf-8", newline="\n")
    print(f"wrote {OUTPUT.relative_to(ROOT)} ({len(content.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
