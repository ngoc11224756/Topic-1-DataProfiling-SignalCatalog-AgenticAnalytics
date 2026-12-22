"""Sinh docs/m1_issues.md từ sổ vấn đề của notebook 01 + 02.

Chạy lại sau mỗi lần chạy notebook để danh sách văn bản luôn khớp dữ liệu:
    python scripts/build_m1_issues.py
"""

from pathlib import Path

import pandas as pd

RES = Path("docs/eda/results")
OUT = Path("docs/m1_issues.md")
RANK = {"P0": 0, "P1": 1, "P2": 2}
# Gộp các loại kiểm tra cùng họ ở mức P2 để danh sách còn khoảng 30–40 dòng
FAMILY = {
    "padded_string": "định dạng chuỗi",
    "hidden_missing": "định dạng chuỗi",
    "near_unique_key": "khoá",
    "no_key": "khoá",
    "null_cooccur": "null_values",
    "orders_without_payments": "orphan_reference",
}


def fmt_rows(g):
    if not g.affected.notna().any():
        return "–"
    r = g.loc[g.affected.idxmax()]
    txt = f"{int(r.affected):,}" + (f" ({r.pct:.2f}%)" if pd.notna(r.pct) else "")
    return txt if len(g) == 1 else f"tối đa {txt}"


def where(g):
    cols = [c if "." in c else f"{t}.{c}" if c else t for t, c in zip(g.table, g.column.fillna(""))]
    cols = list(dict.fromkeys(cols))
    return ", ".join(cols[:3]) + (f" (+{len(cols) - 3})" if len(cols) > 3 else "")


def describe(g):
    d = g.detail.iloc[0] if len(g) == 1 else f"{len(g)} phát hiện; vd: {g.detail.iloc[0]}"
    return f"`{g.check.iloc[0]}` · {d[:160]}"


def conclusion(g):
    n2 = g.n2_conclusion.dropna()
    return f"N2: {n2.iloc[0]}" if len(n2) else f"N1: {g.verdict_final.iloc[0]}"


def to_md(df):
    cell = lambda v: str(v).replace("|", "/").replace("\n", " ")  # noqa: E731
    head = "| " + " | ".join(df.columns) + " |\n|" + "---|" * len(df.columns)
    return head + "".join(
        "\n| " + " | ".join(cell(v) for v in r) + " |" for r in df.itertuples(index=False)
    )


def main():
    L = pd.read_csv(RES / "issues.csv")
    L["family"] = L.check.map(FAMILY).fillna(L.check)
    L.loc[L.priority_final != "P2", "family"] = L.check
    rows = []
    for (_, verdict, prio), g in L.groupby(["family", "verdict_final", "priority_final"]):
        g = g.sort_values("pct", ascending=False)
        rows.append(
            {
                "rank": (RANK[prio], -(g.pct.max() if g.pct.notna().any() else 0)),
                "Mã": g.issue_id.iloc[0] + (f" (+{len(g) - 1})" if len(g) > 1 else ""),
                "Bảng.cột": where(g),
                "Mô tả": describe(g),
                "Số dòng (%)": fmt_rows(g),
                "Mức": prio,
                "Nhận định": verdict,
                "Ảnh hưởng đến đâu": g.impact.iloc[0],
                "Kết luận kiểm chứng": conclusion(g),
                "Đề xuất xử lý": g.action.iloc[0],
            }
        )
    T = pd.DataFrame(rows).sort_values("rank").drop(columns="rank")
    cov = pd.read_csv(RES / "coverage.csv").iloc[0]
    top = (
        L[L.verdict_final == "lỗi thật"]
        .assign(r=L.priority_final.map(RANK))
        .sort_values(["r", "pct"], ascending=[True, False])
        .head(3)
    )
    pc, vc = L.priority_final.value_counts(), L.verdict_final.value_counts()
    md = [
        "# Danh sách vấn đề dữ liệu M1 (Olist, Bronze)",
        "",
        "> Sinh tự động bằng `python scripts/build_m1_issues.py` từ `docs/eda/results/issues.csv`. Không sửa tay; bản đầy đủ từng phát hiện nằm trong CSV.",
        "",
        "## Tóm tắt",
        f"- Giai đoạn dùng được: **{cov['stable_from']} → {cov['stable_to']}** (theo `{cov['column']}`); tháng thưa {cov['sparse']}, rỗng {cov['empty']}.",
        f"- Tổng: **{len(L)} phát hiện** gộp thành {len(T)} dòng (P0 {pc.get('P0', 0)} · P1 {pc.get('P1', 0)} · P2 {pc.get('P2', 0)}); "
        f"lỗi thật {vc.get('lỗi thật', 0)}, đặc thù tự nhiên {vc.get('đặc thù tự nhiên', 0)}, cần xác nhận {vc.get('cần xác nhận', 0)}.",
        "- 3 lưu ý quan trọng nhất khi dùng dữ liệu:",
        *[f"  {i}. {r.detail} → {r.action}" for i, r in enumerate(top.itertuples(), 1)],
        "- Cách xếp mức: **P0** lỗi thật, độ nặng cao hoặc ≥ 1% dòng · **P1** độ nặng trung bình hoặc lỗi thật · **P2** ghi nhận. Đặc thù tự nhiên tối đa P1.",
        "- Mức và nhận định là bản cuối sau notebook 02 (`priority_final`, `verdict_final`). Cột *Kết luận kiểm chứng* ghi `N2` nếu đã kiểm chứng, `N1` nếu mới là nhận định ban đầu.",
        "",
        "## Danh sách",
        "",
        to_md(T),
        "",
    ]
    OUT.write_text("\n".join(md), encoding="utf-8")
    print(f"{OUT}: {len(T)} dòng từ {len(L)} phát hiện")


if __name__ == "__main__":
    main()
