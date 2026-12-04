"""AEGIS-1 — JARVIS #15 & #21: Automation, Monitoring, dan Recovery.

Tiga hal kecil yang sering dilupakan dan justru menentukan umur bot:

* **Scheduler** — pekerjaan berkala (briefing, evaluasi, backup, health) tanpa
  dependensi cron. Idempoten: satu pekerjaan tidak jalan dua kali dalam satu
  jendela, dan kegagalan satu pekerjaan tidak menghentikan yang lain.
* **Health** — umur tick terakhir, error beruntun, ukuran basis data, ruang
  disk, dan heartbeat file. Dipakai dashboard dan watchdog.
* **Backup/restore** — salin basis data + JSONL ke folder bertanggal dengan
  retensi, dan pulihkan tanpa menimpa data yang lebih baru tanpa konfirmasi.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

# --------------------------------------------------------------------------- #
# Scheduler
# --------------------------------------------------------------------------- #
@dataclass
class Job:
    name: str
    every_s: float
    fn: Callable[[], Any]
    last_run: float = 0.0
    runs: int = 0
    failures: int = 0
    last_error: str | None = None

    def due(self, now: float) -> bool:
        return self.last_run <= 0 or (now - self.last_run) >= self.every_s

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "every_s": self.every_s,
            "last_run": self.last_run,
            "runs": self.runs,
            "failures": self.failures,
            "last_error": self.last_error,
        }


class Scheduler:
    """Penjadwal sederhana dan dapat diuji: ``run_due(now)`` mengembalikan hasil."""

    def __init__(self) -> None:
        self.jobs: dict[str, Job] = {}

    def add(self, name: str, every_s: float, fn: Callable[[], Any]) -> Job:
        if every_s <= 0:
            raise ValueError("every_s harus > 0")
        job = Job(name=name, every_s=float(every_s), fn=fn)
        self.jobs[name] = job
        return job

    def run_due(self, now: float | None = None) -> list[dict[str, Any]]:
        now = time.time() if now is None else float(now)
        results: list[dict[str, Any]] = []
        for job in self.jobs.values():
            if not job.due(now):
                continue
            job.last_run = now
            job.runs += 1
            try:
                value = job.fn()
                job.last_error = None
                results.append({"job": job.name, "ok": True, "result": value})
            except Exception as exc:  # noqa: BLE001 - satu job gagal, lainnya jalan
                job.failures += 1
                job.last_error = f"{type(exc).__name__}: {exc}"
                results.append({"job": job.name, "ok": False, "error": job.last_error})
        return results

    def status(self) -> list[dict[str, Any]]:
        return [job.as_dict() for job in self.jobs.values()]



@dataclass
class FeedMonitor:
    """Track public market-data availability without trusting stale snapshots."""

    max_failures: int = 3
    stale_after_s: float = 120.0
    last_success_ts: float | None = None
    last_failure_ts: float | None = None
    source: str = "unavailable"
    last_error_type: str | None = None
    consecutive_failures: int = 0

    def record_success(self, source: str, now: float | None = None) -> None:
        self.last_success_ts = time.time() if now is None else float(now)
        self.source = str(source)[:120]
        self.last_error_type = None
        self.consecutive_failures = 0

    def record_failure(self, error: Exception, now: float | None = None) -> None:
        self.last_failure_ts = time.time() if now is None else float(now)
        self.last_error_type = type(error).__name__
        self.consecutive_failures += 1

    def as_dict(self, now: float | None = None) -> dict[str, Any]:
        stamp = time.time() if now is None else float(now)
        age = (
            None if self.last_success_ts is None
            else max(0.0, stamp - self.last_success_ts)
        )
        if self.consecutive_failures >= self.max_failures:
            state = "DISCONNECTED"
        elif age is not None and age > self.stale_after_s:
            state = "STALE"
        elif self.consecutive_failures:
            state = "DEGRADED"
        elif self.last_success_ts is not None:
            state = "CONNECTED"
        elif self.last_failure_ts is not None:
            state = "DEGRADED"
        else:
            state = "STARTING"
        return {
            "state": state,
            "source": self.source,
            "last_success_ts": self.last_success_ts,
            "last_failure_ts": self.last_failure_ts,
            "age_s": None if age is None else round(age, 1),
            "consecutive_failures": self.consecutive_failures,
            "last_error_type": self.last_error_type,
            "stale_after_s": self.stale_after_s,
        }


# --------------------------------------------------------------------------- #
# Health & heartbeat
# --------------------------------------------------------------------------- #
@dataclass
class HealthReport:
    ok: bool = True
    uptime_s: float = 0.0
    tick_age_s: float | None = None
    tick_count: int = 0
    consecutive_errors: int = 0
    last_error: str | None = None
    db_size_mb: float = 0.0
    disk_free_mb: float = 0.0
    heartbeat_age_s: float | None = None
    issues: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "uptime_s": round(self.uptime_s, 1),
            "tick_age_s": None if self.tick_age_s is None else round(self.tick_age_s, 1),
            "tick_count": self.tick_count,
            "consecutive_errors": self.consecutive_errors,
            "last_error": self.last_error,
            "db_size_mb": round(self.db_size_mb, 2),
            "disk_free_mb": round(self.disk_free_mb, 1),
            "heartbeat_age_s": None if self.heartbeat_age_s is None else round(self.heartbeat_age_s, 1),
            "issues": self.issues,
        }


def check_health(
    started_at: float,
    last_tick_ts: float | None,
    tick_count: int,
    consecutive_errors: int,
    last_error: str | None,
    db_path: str | Path | None = None,
    heartbeat_path: str | Path | None = None,
    max_tick_age_s: float = 120.0,
    min_disk_mb: float = 200.0,
    now: float | None = None,
) -> HealthReport:
    now = time.time() if now is None else float(now)
    report = HealthReport(
        uptime_s=max(0.0, now - started_at),
        tick_count=tick_count,
        consecutive_errors=consecutive_errors,
        last_error=last_error,
    )
    if last_tick_ts is not None:
        report.tick_age_s = max(0.0, now - float(last_tick_ts))
        if report.tick_age_s > max_tick_age_s:
            report.issues.append(f"tick terakhir {report.tick_age_s:.0f}s lalu (> {max_tick_age_s:.0f}s)")

    if db_path:
        path = Path(db_path)
        if path.exists():
            report.db_size_mb = path.stat().st_size / (1024 * 1024)
    try:
        usage = shutil.disk_usage(Path(db_path).parent if db_path else Path.cwd())
        report.disk_free_mb = usage.free / (1024 * 1024)
        if report.disk_free_mb < min_disk_mb:
            report.issues.append(f"ruang disk {report.disk_free_mb:.0f} MB (< {min_disk_mb:.0f} MB)")
    except OSError as exc:
        report.issues.append(f"disk tidak terbaca: {exc}")

    if heartbeat_path:
        hb = Path(heartbeat_path)
        if hb.exists():
            report.heartbeat_age_s = max(0.0, now - hb.stat().st_mtime)
        else:
            report.issues.append("heartbeat belum ada")

    if consecutive_errors >= 3:
        report.issues.append(f"{consecutive_errors} error beruntun")
    report.ok = not report.issues
    return report


def write_heartbeat(path: str | Path, payload: dict[str, Any] | None = None) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    body = {"ts": time.time(), **(payload or {})}
    target.write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
    return target


# --------------------------------------------------------------------------- #
# --------------------------------------------------------------------------- #
# Backup & restore
# --------------------------------------------------------------------------- #
@dataclass
class BackupResult:
    ok: bool
    directory: str = ""
    files: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    error: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "directory": self.directory,
            "files": self.files,
            "removed": self.removed,
            "error": self.error,
        }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_backup_name(name: str) -> bool:
    return (
        bool(name)
        and name not in {".", "..", "manifest.json"}
        and Path(name).name == name
        and "/" not in name
        and "\\" not in name
    )


def _snapshot_file(source: Path, destination: Path) -> None:
    """Create a consistent SQLite snapshot or an fsynced copy of a regular file."""
    if source.suffix.lower() in {".db", ".sqlite", ".sqlite3"}:
        src = sqlite3.connect(
            f"file:{source.resolve().as_posix()}?mode=ro",
            uri=True,
            timeout=30.0,
        )
        dst = sqlite3.connect(destination, timeout=30.0)
        try:
            src.backup(dst, pages=256, sleep=0.05)
            # Source DBs may use WAL. A portable backup snapshot must be
            # self-contained and must not depend on sidecar -wal/-shm files.
            dst.execute("PRAGMA synchronous=FULL")
            journal_mode = dst.execute("PRAGMA journal_mode=DELETE").fetchone()
            if not journal_mode or str(journal_mode[0]).lower() != "delete":
                raise RuntimeError("snapshot SQLite tidak dapat dipindahkan ke journal_mode=DELETE")
            result = dst.execute("PRAGMA integrity_check").fetchone()
            if not result or result[0] != "ok":
                raise RuntimeError(f"SQLite backup integrity_check gagal: {result}")
            dst.commit()
        finally:
            dst.close()
            src.close()
        with destination.open("rb") as handle:
            os.fsync(handle.fileno())
        return

    before = source.stat()
    with source.open("rb") as src, destination.open("xb") as dst:
        shutil.copyfileobj(src, dst, length=1024 * 1024)
        dst.flush()
        os.fsync(dst.fileno())
    after = source.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise RuntimeError(f"sumber berubah saat backup dibuat: {source.name}")
    shutil.copystat(source, destination, follow_symlinks=True)


def verify_backup(backup_dir: str | Path) -> dict[str, Any]:
    """Validate the manifest, every file digest, and SQLite database snapshots."""
    source = Path(backup_dir)
    if not source.is_dir():
        raise ValueError("direktori backup tidak ditemukan")
    manifest_path = source / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError("manifest backup tidak ditemukan; backup lama tidak dapat diverifikasi")

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError("manifest backup rusak atau tidak terbaca") from exc

    if manifest.get("format") != "aegis-backup" or manifest.get("version") != 1:
        raise ValueError("format atau versi manifest backup tidak didukung")
    entries = manifest.get("files")
    if not isinstance(entries, list) or not entries:
        raise ValueError("manifest tidak memuat daftar file")

    expected: set[str] = {"manifest.json"}
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("entri manifest tidak valid")
        name = entry.get("name")
        if not isinstance(name, str) or not _safe_backup_name(name) or name in expected:
            raise ValueError("nama file pada manifest tidak aman atau duplikat")
        expected.add(name)
        item = source / name
        if not item.is_file() or item.is_symlink():
            raise ValueError(f"file backup tidak ditemukan atau bukan file biasa: {name}")
        if item.stat().st_size != entry.get("size"):
            raise ValueError(f"ukuran file backup tidak cocok: {name}")
        if _sha256(item) != entry.get("sha256"):
            raise ValueError(f"checksum file backup tidak cocok: {name}")
        if entry.get("kind") == "sqlite":
            connection = sqlite3.connect(f"file:{item.resolve().as_posix()}?mode=ro", uri=True)
            try:
                result = connection.execute("PRAGMA integrity_check").fetchone()
                if not result or result[0] != "ok":
                    raise ValueError(f"database backup tidak lolos integrity_check: {name}")
            finally:
                connection.close()

    actual = {item.name for item in source.iterdir() if item.is_file()}
    if actual != expected:
        unexpected = sorted(actual - expected)
        missing = sorted(expected - actual)
        raise ValueError(f"isi folder tidak cocok dengan manifest; extra={unexpected}, missing={missing}")
    return manifest


def backup(
    files: list[str | Path],
    dest_dir: str | Path,
    keep: int = 7,
    stamp: str | None = None,
) -> BackupResult:
    """Create a verified, manifest-backed backup and publish it atomically.

    SQLite files are copied via SQLite's online backup API, so committed WAL
    data is included. Missing inputs fail the backup instead of silently
    publishing an incomplete snapshot. Retention runs only after verification.
    """
    dest_root = Path(dest_dir)
    label = stamp or time.strftime("%Y%m%d-%H%M%S") + f"-{time.time_ns() % 1_000_000_000:09d}"
    if not _safe_backup_name(label):
        return BackupResult(ok=False, error="label backup tidak valid")
    target = dest_root / label
    temp = dest_root / f".{label}.tmp-{uuid.uuid4().hex}"
    copied: list[str] = []
    try:
        if not files:
            raise ValueError("daftar sumber backup kosong")
        sources = [Path(item) for item in files]
        names = [item.name for item in sources]
        if len(set(names)) != len(names):
            raise ValueError("nama file sumber backup harus unik")
        if any(not _safe_backup_name(name) for name in names):
            raise ValueError("nama file sumber backup tidak aman")
        missing = [str(item) for item in sources if not item.is_file() or item.is_symlink()]
        if missing:
            raise FileNotFoundError("sumber backup hilang/tidak aman: " + ", ".join(missing))
        if target.exists():
            raise FileExistsError(f"tujuan backup sudah ada: {target}")

        dest_root.mkdir(parents=True, exist_ok=True)
        temp.mkdir(mode=0o700)
        entries: list[dict[str, Any]] = []
        for source in sources:
            destination = temp / source.name
            _snapshot_file(source, destination)
            kind = "sqlite" if source.suffix.lower() in {".db", ".sqlite", ".sqlite3"} else "file"
            entries.append({
                "name": source.name,
                "kind": kind,
                "size": destination.stat().st_size,
                "sha256": _sha256(destination),
            })
            copied.append(source.name)

        manifest = {
            "format": "aegis-backup",
            "version": 1,
            "created_at": time.time(),
            "files": entries,
        }
        manifest_path = temp / "manifest.json"
        with manifest_path.open("x", encoding="utf-8") as handle:
            json.dump(manifest, handle, ensure_ascii=False, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())

        # Verify the staged folder before making it visible as a completed backup.
        verify_backup(temp)
        os.replace(temp, target)
        try:
            directory_fd = os.open(dest_root, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            pass
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        shutil.rmtree(temp, ignore_errors=True)
        return BackupResult(
            ok=False,
            directory=str(target),
            files=copied,
            error=f"{type(exc).__name__}: {exc}",
        )

    removed: list[str] = []
    if keep > 0:
        existing = sorted(
            (p for p in dest_root.iterdir() if p.is_dir() and not p.name.startswith(".")),
            key=lambda p: p.stat().st_mtime_ns,
            reverse=True,
        )
        for old in existing[keep:]:
            try:
                shutil.rmtree(old)
                removed.append(old.name)
            except OSError:
                continue
    return BackupResult(ok=True, directory=str(target), files=copied, removed=removed)


def restore(
    backup_dir: str | Path,
    target_dir: str | Path,
    overwrite: bool = False,
) -> list[str]:
    """Restore only a fully verified backup; existing files are never overwritten by default.

    All source files are verified and staged before any destination is replaced.
    On an overwrite failure, previously replaced destinations are rolled back.
    """
    source = Path(backup_dir)
    manifest = verify_backup(source)
    target = Path(target_dir)
    target.mkdir(parents=True, exist_ok=True)

    entries = manifest["files"]
    eligible: list[dict[str, Any]] = []
    for entry in entries:
        name = entry["name"]
        destination = target / name
        if destination.exists() and not overwrite:
            continue
        eligible.append(entry)
    if not eligible:
        return []

    stage = Path(tempfile.mkdtemp(prefix=".aegis-restore-", dir=target))
    rollback = stage / "rollback"
    prepared = stage / "prepared"
    rollback.mkdir()
    prepared.mkdir()
    replaced: list[str] = []
    created: list[str] = []
    try:
        for entry in eligible:
            name = entry["name"]
            shutil.copy2(source / name, prepared / name)
            if overwrite and (target / name).exists():
                shutil.copy2(target / name, rollback / name)

        for entry in eligible:
            name = entry["name"]
            destination = target / name
            os.replace(prepared / name, destination)
            replaced.append(name)
            if not (rollback / name).exists():
                created.append(name)
    except OSError as exc:
        for name in reversed(replaced):
            original = rollback / name
            destination = target / name
            try:
                if original.exists():
                    os.replace(original, destination)
                else:
                    destination.unlink(missing_ok=True)
            except OSError:
                pass
        raise RuntimeError(f"restore gagal; rollback dicoba: {exc}") from exc
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    return [entry["name"] for entry in eligible]
