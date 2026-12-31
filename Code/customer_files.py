"""Resolve a selected customer list independently of the office sent to BRIM."""

from pathlib import Path
import re


def office_from_filename(filename):
    stem, ext = filename[:-4], filename[-4:]
    office, separator, label = stem.partition("_")
    if (ext.lower() != ".txt" or not re.fullmatch(r"[A-Za-z0-9-]+", office)
            or (separator and not label.strip()) or any(c in filename for c in "/\\:\0")):
        raise ValueError("Tên file cần có dạng OFFICE.txt hoặc OFFICE_nhãn.txt.")
    return office


def _directory(root, env):
    if env not in ("TEST", "STG"):
        raise ValueError("Môi trường không hợp lệ.")
    return Path(root) / "ofc_cd" / env.lower()


def _read(path):
    try:
        if path.is_symlink() or not path.is_file():
            raise ValueError("Không tìm thấy file customer trong môi trường đã chọn.")
        with path.open(encoding="utf-8-sig") as stream:
            lines = [code for line in stream if (code := line.strip())]
    except (OSError, UnicodeError) as exc:
        raise ValueError("Không đọc được file customer. Kiểm tra quyền đọc và mã hóa UTF-8.") from exc
    if not lines:
        raise ValueError("File không có mã customer.")
    codes = list(dict.fromkeys(lines))
    return codes, len(lines) - len(codes)


def load_customers(root, env, filename, office, expected_count=None):
    if office_from_filename(filename) != office:
        raise ValueError("Office không khớp với tên file customer.")
    codes, duplicates = _read(_directory(root, env) / filename)
    if expected_count is not None and len(codes) != expected_count:
        raise ValueError("Số customer đã thay đổi. Hãy quét lại file trước khi tạo batch mới.")
    return codes, duplicates


def customer_files(root, env):
    files = []
    for path in sorted(_directory(root, env).glob("*.txt"), key=lambda p: p.name.casefold()):
        try:
            office = office_from_filename(path.name)
        except ValueError:
            continue
        item = {"filename": path.name, "office_code": office}
        try:
            codes, duplicates = _read(path)
            item.update(customer_count=len(codes), duplicate_count=duplicates)
        except ValueError as exc:
            item.update(customer_count=0, error=str(exc))
        files.append(item)
    return files
