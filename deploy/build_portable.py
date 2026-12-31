"""Bundle this Windows Python installation and the app's runtime dependencies."""

import argparse
import platform
import sys
from importlib.metadata import distribution
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name


ROOT = Path(__file__).resolve().parents[1]
BASE = Path(sys.base_prefix)
DIST = ROOT / "dist"


def runtime_packages():
    pending = [
        Requirement(line)
        for raw in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if (line := raw.partition("#")[0].strip())
    ]
    included = set()
    while pending:
        req = pending.pop()
        if req.marker and not req.marker.evaluate():
            continue
        name = canonicalize_name(req.name)
        package = distribution(name)
        if not req.specifier.contains(package.version):
            raise RuntimeError(f"{req} required, found {package.version}")
        if name not in included:
            included.add(name)
            pending.extend(Requirement(dep) for dep in package.requires or ())
            yield package


def add_runtime(archive):
    tag = f"python{sys.version_info.major}{sys.version_info.minor}"
    for name in ("python.exe", "python3.dll", f"{tag}.dll", "LICENSE.txt"):
        archive.write(BASE / name, f"runtime/{name}")
    for dll in BASE.glob("vcruntime*.dll"):
        archive.write(dll, f"runtime/{dll.name}")
    # Restrict module lookup to the extracted folder, even on another Python host.
    archive.writestr(f"runtime/{tag}._pth", "Lib\nDLLs\nLib\\site-packages\n..\n")
    for folder in ("DLLs", "Lib"):
        for parent, dirs, files in (BASE / folder).walk():
            dirs[:] = sorted(set(dirs) - {"site-packages", "__pycache__", "test", "idlelib",
                                           "ensurepip", "venv", "tkinter", "turtledemo"})
            for name in sorted(files):
                path = parent / name
                if path.suffix in {".py", ".pyd", ".dll", ".txt", ".pem", ".pickle"}:
                    archive.write(path, Path("runtime") / path.relative_to(BASE))

    versions = []
    for package in runtime_packages():
        versions.append(f"{package.name}=={package.version}")
        if not package.files:
            raise RuntimeError(f"No installed file list for {package.name}")
        for item in package.files:
            if ".." in item.parts or item.is_absolute() or "__pycache__" in item.parts:
                continue
            if item.name == "direct_url.json" or item.suffix == ".pyc":
                continue
            archive.write(package.locate_file(item), Path("runtime/Lib/site-packages") / item)
    archive.writestr("runtime/versions.txt", "\n".join(sorted(versions)) + "\n")


def add_private_config(archive):
    config = ROOT / "config.json"
    offices = ROOT / "ofc_cd"
    if not config.is_file() or config.is_symlink() or not offices.is_dir():
        raise SystemExit("Private build requires config.json and ofc_cd/ in the project root.")
    if offices.is_symlink() or offices.is_junction():
        raise SystemExit("Expected a local ofc_cd directory.")
    archive.write(config, "config.json")
    for path in sorted(offices.rglob("*")):
        if path.is_symlink() or path.is_junction():
            raise SystemExit("Links are not supported in ofc_cd.")
        archive.write(path, path.relative_to(ROOT))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-config", action="store_true",
                        help="Create a separate private ZIP with config.json and ofc_cd/ (unencrypted).")
    args = parser.parse_args()
    if (sys.platform != "win32" or platform.machine() != "AMD64"
            or sys.version_info[:2] != (3, 12) or sys.maxsize <= 2**32):
        raise SystemExit("Build with Python 3.12 x64 on Windows.")
    DIST.mkdir(exist_ok=True)
    suffix = "-private" if args.include_config else ""
    output = DIST / f"toolReadJson-win-x64{suffix}.zip"
    temp = output.with_suffix(".zip.tmp")
    with ZipFile(temp, "w", ZIP_DEFLATED, compresslevel=5) as archive:
        for name in ("app_web.py", "web_case_search.py", "web_filter.py", "README.md", "WEB_README.md",
                     "webui/index.html", "webui/styles.css", "requirements.txt"):
            archive.write(ROOT / name, name)
        for path in sorted((ROOT / "Code").glob("*.py")):
            if path.name != "test.py":
                archive.write(path, path.relative_to(ROOT))
        launcher = ROOT / "deploy" / "portable"
        archive.writestr("Start.cmd", (launcher / "Start.cmd").read_text(encoding="ascii").replace("\n", "\r\n"))
        archive.write(launcher / "start_portable.py", "start_portable.py")
        add_runtime(archive)
        if args.include_config:
            add_private_config(archive)
    temp.replace(output)
    print(output)


if __name__ == "__main__":
    main()
