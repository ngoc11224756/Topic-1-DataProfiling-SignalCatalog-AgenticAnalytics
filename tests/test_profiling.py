"""Unit test cho bước nạp kết quả profiling (không cần Spark hay PostgreSQL)."""

from __future__ import annotations

from pathlib import Path

from src.pipeline.profiling import load_results, main, table_name


def test_table_name_is_prefixed_and_safe() -> None:
    assert table_name(Path("issues.csv")) == "eda_issues"
    assert table_name(Path("FK-Orphans v2.csv")) == "eda_fk_orphans_v2"


def test_load_results_skips_empty_and_adds_loaded_at(tmp_path: Path) -> None:
    (tmp_path / "issues.csv").write_text("check,affected\nnull_rate,10\n", encoding="utf-8")
    (tmp_path / "drift.csv").write_text("", encoding="utf-8")
    frames = load_results(tmp_path)
    assert list(frames) == ["eda_issues"]
    assert "loaded_at" in frames["eda_issues"].columns


def test_dry_run_lists_tables_without_db(tmp_path: Path, capsys) -> None:
    (tmp_path / "profile.csv").write_text("table,column\norders,order_id\n", encoding="utf-8")
    main(["--dry-run", "--results-dir", str(tmp_path)])
    assert "dq.eda_profile: 1 dòng" in capsys.readouterr().out
