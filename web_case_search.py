"""Select small, disjoint test sets from already filtered invoice rows."""

from typing import Any, Dict, List, Sequence

import pandas as pd

from web_filter import NULLISH_TEXT_VALUES


def select_test_cases(
    frame: pd.DataFrame, type_field: str, required_types: List[str], case_count: int,
    excluded_bl_numbers: Sequence[str] = (),
    *, same_invoice_only: bool = False,
) -> Dict[str, Any]:
    required = list(dict.fromkeys(str(value).strip().upper() for value in required_types if str(value).strip()))
    if not required or len(required) > 20:
        raise ValueError("Nhập từ 1 đến 20 loại dữ liệu cần tìm.")
    if not 1 <= case_count <= 100:
        raise ValueError("Số case phải từ 1 đến 100.")
    missing_columns = [name for name in ("INV_NO", "BL_SRC_NO", type_field) if name not in frame.columns]
    if missing_columns:
        raise ValueError("Thiếu cột: " + ", ".join(missing_columns))

    def clean(column):
        return frame[column].astype("string").str.strip()

    # Positional IDs work even if the input index is duplicated. Missing invoice/BL
    # identifiers cannot be used as evidence that two rows share a business key.
    work = pd.DataFrame({
        "inv": clean("INV_NO").to_numpy(),
        "bl": clean("BL_SRC_NO").to_numpy(),
        "kind": clean(type_field).str.upper().to_numpy(),
        "position": range(len(frame)),
    })
    valid_keys = ~work["inv"].str.upper().isin(NULLISH_TEXT_VALUES) & ~work["bl"].str.upper().isin(NULLISH_TEXT_VALUES)
    work = work.loc[valid_keys & work["inv"].notna() & work["bl"].notna() & work["kind"].isin(required)]
    if excluded_bl_numbers:
        excluded = {bl.strip() for bl in excluded_bl_numbers}
        work = work.loc[~work["bl"].isin(excluded)]
    work = work.drop_duplicates(["inv", "bl", "kind"])
    # Keep only a representative row per INV + BL + requested type.
    by_bl = {}
    for inv, bl, kind, position in work.itertuples(index=False, name=None):
        by_bl.setdefault(bl, {}).setdefault(inv, {})[kind] = int(position)

    wanted = set(required)
    coverage = {bl: set().union(*(set(rows) for rows in invoices.values())) for bl, invoices in by_bl.items()}
    unused = set(by_bl)
    cases = []

    def pick_from_bl(bl, missing):
        invoices = by_bl[bl]
        # Prefer the invoice covering most of the still-needed types, then fill
        # from other invoices within this BL only when necessary.
        ranked = sorted(invoices.values(), key=lambda rows: -len(set(rows) & missing))
        picked = {}
        for rows in ranked:
            for kind in required:
                if kind in missing and kind in rows and kind not in picked:
                    picked[kind] = rows[kind]
        return picked

    def add_case(picked, bls):
        unused.difference_update(bls)
        positions = [picked[kind] for kind in required]
        invs = list(dict.fromkeys(str(frame.iloc[pos]["INV_NO"]).strip() for pos in positions))
        cases.append({
            "case_no": len(cases) + 1,
            "match_mode": "same_invoice_bl" if len(bls) == 1 and len(invs) == 1 else "same_bl" if len(bls) == 1 else "multiple_bls",
            "invoice_numbers": invs,
            "bl_numbers": bls,
            "row_positions": positions,
            "types": required.copy(),
        })

    # Complete INV + BL sets take precedence across the entire dataset.
    for bl, invoices in by_bl.items():
        complete = next((rows for rows in invoices.values() if wanted <= set(rows)), None)
        if complete is not None:
            add_case(complete, [bl])
            if len(cases) == case_count:
                break

    # Next prefer one BL, even when several invoices supply its requested types.
    if not same_invoice_only and len(cases) < case_count:
        for bl in by_bl:
            if bl in unused and wanted <= coverage[bl]:
                add_case(pick_from_bl(bl, wanted), [bl])
                if len(cases) == case_count:
                    break

    # Finally assemble missing types from further BLs. Greedy coverage is stable
    # in input order; this is representative sampling, not an optimal set solver.
    while not same_invoice_only and len(cases) < case_count:
        available = set().union(*(coverage[bl] for bl in by_bl if bl in unused))
        if not wanted <= available:
            break
        missing = wanted.copy()
        picked = {}
        bls = []
        while missing:
            candidates = [bl for bl in by_bl if bl in unused and bl not in bls]
            bl = max(candidates, key=lambda key: len(coverage[key] & missing))
            rows = pick_from_bl(bl, missing)
            picked.update(rows)
            missing.difference_update(rows)
            bls.append(bl)
        add_case(picked, bls)

    remaining = set().union(*(coverage[bl] for bl in by_bl if bl in unused))
    return {
        "required_types": required,
        "requested_cases": case_count,
        "found_cases": len(cases),
        "shortfall": case_count - len(cases),
        "missing_types": [kind for kind in required if kind not in set(work["kind"])],
        "remaining_missing_types": [kind for kind in required if kind not in remaining] if len(cases) < case_count else [],
        "cases": cases,
    }
