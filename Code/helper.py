import json
import time
from datetime import datetime, timedelta
import requests
from getNewToken import BatchAuth
from util import check_cancelled

# ---- thời gian ----
def _p(s, fmt="%Y%m%d"): return datetime.strptime(s, fmt)
def _f(d, fmt="%Y%m%d"): return d.strftime(fmt)
def split_interval_str(fm, to):
    a, b = _p(fm), _p(to)
    mid = a + (b - a)/2
    left  = (_f(a), _f(mid))
    right = (_f(mid + timedelta(days=1)), _f(b))
    return left, right

# ---- chuẩn hoá JSON ----
def extract_records(payload):
    if isinstance(payload, list): return payload
    if isinstance(payload, dict):
        for k in ['data','items','results','rows','content','list','records']:
            v = payload.get(k)
            if isinstance(v, list): return v
        return [payload]
    return []

# ---- HTTP session với retry “nhẹ” ----
def build_session():
    s = requests.Session()
    s.headers.update({
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    })
    return s

def _post(session, url, headers, body, timeout=120):
    return session.post(url, headers=headers, data=json.dumps(body), timeout=timeout)

def window_body(base_body, office, customers, fm, to, source_codes):
    return {
        **base_body,
        "ofc_cd": office,
        "fm_inv_issue_date": fm,
        "to_inv_issue_date": to,
        "cust_cd": [{"cust_cd": c} for c in customers],
        "source_code": [{"source_code": s} for s in source_codes],
        "fields": ["ZZ_IF_ID", "INV_NO", "INV_CUST_CD", "BL_SRC_NO", "INV_ISS_CURR_CD"],
    }


def handle_response(response, body, rows):
    """Consume a successful response or return disjoint subrequests for a retry."""
    fm, to = body["fm_inv_issue_date"], body["to_inv_issue_date"]
    if response is None:
        if fm == to:
            raise RuntimeError(f"Lỗi kết nối API ngày {fm}")
        reason = "Lỗi kết nối API"
    elif response.status_code == 204:
        return []
    elif response.status_code == 200:
        try:
            payload = response.json()
        except ValueError:
            raise RuntimeError(f"API trả về JSON không hợp lệ ({fm}–{to})") from None
        if not isinstance(payload, (list, dict)):
            raise RuntimeError(f"API trả về dữ liệu không hợp lệ ({fm}–{to})")
        rows.extend(extract_records(payload))
        return []
    else:
        reason = f"HTTP {response.status_code}"
        preview = (getattr(response, "text", "") or "")[:160]
        if response.status_code in (401, 403, 429) or not (
            500 <= response.status_code < 600 or "TooBigBody" in preview or "Body buffer overflow" in preview
        ):
            raise RuntimeError(f"{reason} khi lấy dữ liệu {fm}–{to}")

    if fm < to:
        return [dict(body, fm_inv_issue_date=a, to_inv_issue_date=b) for a, b in split_interval_str(fm, to)]
    sources = body["source_code"]
    if len(sources) > 1:
        return [dict(body, source_code=[source]) for source in sources]
    customers = body["cust_cd"]
    if len(customers) > 1:
        mid = len(customers) // 2
        return [dict(body, cust_cd=chunk) for chunk in (customers[:mid], customers[mid:])]
    raise RuntimeError(f"{reason} khi lấy dữ liệu {fm}–{to}")


def fetch_window_adaptive(self, session, base_url, headers, base_body,
                          office, customers, fm, to, source_codes,
                          min_unit_days=1, *, auth=None):
    auth = auth or BatchAuth(self, headers)
    all_rows = []

    def call(body):
        check_cancelled(self)
        time.sleep(0.05)
        sent = auth.snapshot()
        try:
            resp = _post(session, base_url, sent, body)
            check_cancelled(self)
            if resp.status_code == 401:
                sent = auth.refresh(sent)
                check_cancelled(self)
                resp = _post(session, base_url, sent, body)
                if resp.status_code == 401:
                    auth.rejected(resp)
            if resp.status_code in (200, 204):
                auth.accepted(sent)
            return resp
        except requests.RequestException:
            return None

    def fetch(body, depth=0):
        resp = call(body)
        check_cancelled(self)
        parts = handle_response(resp, body, all_rows)
        if parts and resp is not None and resp.status_code not in (502, 504):
            time.sleep(min(8, 0.5 * (2 ** depth)) + 0.2)
        for part in parts:
            fetch(part, depth + 1)

    fetch(window_body(base_body, office, customers, fm, to, source_codes))
    return all_rows
