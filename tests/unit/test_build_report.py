"""RJ-10: the single-document report is built from the sections and kept up to date."""

from __future__ import annotations

from pathlib import Path

from tools import build_report


def test_the_versioned_single_document_is_up_to_date() -> None:
    assert build_report.main(["--check"]) == 0, "run: python -m tools.build_report"


def test_every_section_goes_in_order_after_a_title_page_and_an_index() -> None:
    content = build_report.build()
    titles = [
        build_report.title_of((build_report.REPORT_DIR / name).read_text(encoding="utf-8"))
        for name in build_report.SECTIONS
    ]
    positions = [content.index(f"\n# {t}\n") for t in titles]
    assert positions == sorted(positions)  # the model's order
    assert content.index("## Índice") < positions[0]
    for t in titles:
        assert f"](#{build_report.slug(t)})" in content


def test_slugs_follow_the_renderers_rule() -> None:
    assert build_report.slug("# 1. Servicio y garantías") == "1-servicio-y-garantías"
    assert build_report.slug("# Referencias y avisos de terceros") == (
        "referencias-y-avisos-de-terceros"
    )


def test_the_output_sits_next_to_the_sections(tmp_path: Path) -> None:
    # relative links (../../src/...) keep working only if the output is in the same folder
    assert build_report.OUTPUT.parent == build_report.REPORT_DIR
