"""Sinh docs/m1/m1_issues.md từ sổ vấn đề của notebook 01 + 02.

Chạy lại sau mỗi lần chạy notebook để danh sách văn bản luôn khớp dữ liệu:
    python scripts/build_m1_issues.py
"""

from pathlib import Path

import pandas as pd

RES = Path("docs/eda/results")
OUT = Path("docs/m1/m1_issues.md")
RANK = {"P0": 0, "P1": 1, "P2": 2}
# Vấn đề nhóm đã xác nhận ngoài notebook 02 (review PR, họp nhóm). Thêm dòng khi nhóm chốt thêm.
# Khoá là tên kiểm tra, hoặc "kiểm tra@bảng" khi chỉ xác nhận một bảng.
MEET = "họp nhóm 22/12 (Quốc)"
CONFIRMED = {
    "repeat_customer_id": MEET,
    "duplicate_review_id": MEET + ": khách đánh giá lại là có thật, chỉ cần quy tắc chọn điểm",
    "orders_without_items": MEET,
    "sparse_month": MEET,
    "edge_no_delivered": MEET,
    "orphan_reference@products": MEET
    + ": Silver bù bản dịch pc_gamer, portateis_cozinha_e_preparadores_de_alimentos",
    "status_date_conflict": MEET
    + ": delivered thiếu ngày duyệt đều mua 01–02/2017 (ghi thiếu theo đợt); canceled có ngày nhận phần lớn ở 10/2016",
    "zero_weight": MEET + ": cùng danh mục, cùng kích thước, là cân nặng bị bỏ trống",
    "join_fanout": "review PR #6 (Diệp)",
    "time_order": "review PR #6 (Ngọc, Diệp: chỉ kiểm theo quy trình)",
    "payment_vs_items": "review PR #6 (Diệp: làm tròn xu); họp nhóm 22/12 (GMV chỉ price)",
    "review_before_purchase": "review PR #6 (Ngọc, Diệp: so theo ngày)",
    "payment_sequence_gap": "review PR #6 (Long #1)",
    "catalog_only_sold": "review PR #6 (Long #2)",
    "spelling_in_names": "review PR #6 (Long #3)",
    "review_before_delivery": "review PR #6 (Long #4)",
    "review_on_undelivered": "review PR #6 (Long #5, chốt ở M2)",
    "leading_zero_code": "review PR #6 (Long #6)",
}


# Cách xử lý nhóm chốt sau notebook, ghi đè cột action. Khoá "kiểm tra@cột" hoặc "kiểm tra".
MEET2 = "họp nhóm 23/12"
DECIDED = {
    "time_order@order_approved_at, order_delivered_carrier_date": "vẫn tính vào chỉ số; gắn cờ is_approval_logged_late",
    "time_order": "gắn cờ has_timestamp_anomaly, loại khỏi chỉ số thời gian, không xoá",
}


# Các loại kiểm tra nói cùng một chuyện, gộp thành một vấn đề
MERGE = {"edge_no_delivered": "sparse_month"}


def confirm_src(r):
    return CONFIRMED.get(f"{r.check}@{r.table}") or CONFIRMED.get(r.check, "")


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
    return " + ".join(f"`{c}`" for c in g.check.unique()) + f" · {d}"


def conclusion(g):
    n2 = g.n2_conclusion.dropna()
    return n2.iloc[0] if len(n2) else f"(N1) {g.verdict_final.iloc[0]}"


def confirmed_by(g):
    src = (["notebook 02"] if g.n2_conclusion.notna().any() else []) + list(dict.fromkeys(g.src))
    return "; ".join(x for x in src if x) or "chưa (nhận định của notebook 01)"


def to_md(df):
    cell = lambda v: str(v).replace("|", "/").replace("\n", " ")  # noqa: E731
    head = "| " + " | ".join(df.columns) + " |\n|" + "---|" * len(df.columns)
    return head + "".join(
        "\n| " + " | ".join(cell(v) for v in r) + " |" for r in df.itertuples(index=False)
    )


def details(T):
    out = []
    for i, r in enumerate(T.to_dict("records"), 1):
        out += [
            f'<a id="{i}"></a>',
            f"### {i}. {r['Mã']} · {r['Mức']} · {r['Nhận định']}",
            "",
            f"- **Mô tả:** {r['Mô tả']}",
            f"- **Bảng.cột:** {r['Bảng.cột']} · **Số dòng:** {r['Số dòng (%)']}",
            f"- **Ảnh hưởng:** {r['Ảnh hưởng đến đâu']}",
            f"- **Kết luận kiểm chứng:** {r['Kết luận kiểm chứng']}",
            f"- **Xác nhận bởi:** {r['Xác nhận bởi']}",
            f"- **Đề xuất xử lý:** {r['Đề xuất xử lý']}",
            "",
        ]
    return out


def main():
    L = pd.read_csv(RES / "issues.csv")
    dec = [DECIDED.get(f"{r.check}@{r.column}") or DECIDED.get(r.check) for r in L.itertuples()]
    L["action"] = [d or a for d, a in zip(dec, L.action)]
    L["src"] = [
        "; ".join(x for x in (confirm_src(r), MEET2 if d else "") if x)
        for r, d in zip(L.itertuples(), dec)
    ]
    L["group"] = L.check.replace(MERGE)
    keep = L.priority_final.isin(["P0", "P1"]) | L.n2_conclusion.notna() | (L.src != "")
    rest = L[~keep]
    rows = []
    for (_, verdict, prio), g in L[keep].groupby(["group", "verdict_final", "priority_final"]):
        g = g.sort_values("pct", ascending=False)
        rows.append(
            {
                "rank": (RANK[prio], -(g.pct.max() if g.pct.notna().any() else 0)),
                "Mã": g.issue_id.iloc[0] + (f" (+{len(g) - 1})" if len(g) > 1 else ""),
                "Bảng.cột": where(g),
                "Mô tả": describe(g),
                "Vấn đề": f"`{where(g).split(', ')[0]}`: {g.detail.iloc[0][:80]}",
                "Số dòng (%)": fmt_rows(g),
                "Mức": prio,
                "Nhận định": verdict,
                "Ảnh hưởng đến đâu": g.impact.iloc[0],
                "Kết luận kiểm chứng": conclusion(g),
                "Xác nhận bởi": confirmed_by(g),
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
    kc = L[keep].priority_final.value_counts()
    md = [
        "# Danh sách vấn đề dữ liệu M1 (Olist, Bronze)",
        "",
        "> Sinh tự động bằng `python scripts/build_m1_issues.py` từ `docs/eda/results/issues.csv`. Không sửa tay; bản đầy đủ từng phát hiện nằm trong CSV.",
        "",
        "## Tóm tắt",
        f"- Giai đoạn dùng được: **{cov['stable_from']} → {cov['stable_to']}** (theo `{cov['column']}`); tháng thưa {cov['sparse']}, rỗng {cov['empty']}.",
        f"- Sổ này gồm **{len(T)} vấn đề** ({int(keep.sum())} phát hiện): mọi vấn đề P0/P1 và các vấn đề nhóm đã xác nhận "
        f"(notebook 02, review PR, họp nhóm). Trong đó P0 {kc.get('P0', 0)} · P1 {kc.get('P1', 0)} · P2 {kc.get('P2', 0)} phát hiện.",
        f"- Notebook 01 ghi tổng cộng {len(L)} phát hiện; {len(rest)} phát hiện còn lại là ghi nhận P2 đã có cách xử lý mặc định, chỉ nằm trong `issues.csv` (xem cuối trang).",
        "- 3 lưu ý quan trọng nhất khi dùng dữ liệu:",
        *[f"  {i}. {r.detail} → {r.action}" for i, r in enumerate(top.itertuples(), 1)],
        "- Cách xếp mức: **P0** lỗi thật, độ nặng cao hoặc ≥ 1% dòng · **P1** độ nặng trung bình hoặc lỗi thật · **P2** ghi nhận. Đặc thù tự nhiên tối đa P1.",
        "- Mức và nhận định là bản cuối sau notebook 02 (`priority_final`, `verdict_final`). Cột *Xác nhận bởi* cho biết vấn đề được kiểm chứng hoặc chốt ở đâu; `(N1)` là nhận định của notebook 01, chưa kiểm chứng riêng.",
        "",
        "## Tổng quan",
        "",
        to_md(
            T.assign(Mã=[f"[{m}](#{i})" for i, m in enumerate(T["Mã"], 1)])[
                ["Mã", "Vấn đề", "Số dòng (%)", "Mức", "Nhận định"]
            ]
        ),
        "",
        "## Chi tiết",
        "",
        *details(T),
        "## Ghi nhận khác (chỉ trong issues.csv)",
        "",
        "Ghi nhận P2 (đặc thù hiển nhiên hoặc kết quả của kiểm tra tổng quát), đã có cách xử lý mặc định, không cần nhóm quyết định. Sang M3 các loại này thành cảnh báo có ngưỡng, không phải check báo lỗi.",
        "",
        ", ".join(f"`{k}` {v}" for k, v in rest.check.value_counts().items()) + ".",
        "",
    ]
    OUT.write_text("\n".join(md), encoding="utf-8")
    print(f"{OUT}: {len(T)} vấn đề ({int(keep.sum())}/{len(L)} phát hiện)")


if __name__ == "__main__":
    main()
