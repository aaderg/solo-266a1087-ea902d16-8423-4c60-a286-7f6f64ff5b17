"""Per-call storage, checkpoint state, archive closure and restart recovery.

Layout under ``data_dir``::

    calls/<call_id>/
        raw.ogg          # exact bytes received from the upload (append-only,
                         # bad pages and partial tails are kept as evidence)
        archive.ogg      # finalized playable archive: every accepted good
                         # page verbatim (bad segments removed) + EOS page
        meta.json        # authoritative small state document (atomic rename)

Bad-segment model
-----------------
When the streaming validator hits a bad page it does not terminate the call.
It records a *bad segment* covering ``[bad_page_start, next_qualified_page)``
and keeps accepting pages after the qualified page.  Only accepted (good)
pages are ever exposed through the playable view / archive; the raw spool
keeps every uploaded byte.  If no qualified page appears within 1 MiB after
the bad page, or the upload ends while the parser is still scanning, the
call is finalized the legacy way with the original bad page reason/offset.

Memory discipline: upload bytes pass through fixed-size reads straight to
``raw.ogg``; page parsing keeps at most one page plus a <= 1 MiB resync
window buffered; archives and downloads are streamed with fixed buffers and
all state that must survive a hard restart is recoverable by re-scanning
``raw.ogg``.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from . import ogg

CHUNK_COPY = 1 << 16  # 64 KiB

STATUS_UPLOADING = "uploading"
STATUS_COMPLETED = "completed"
STATUS_ABORTED = "aborted"
STATUS_REJECTED = "rejected"

# Closure / abort reasons (non-bad-page stops)
REASON_CLIENT_DISCONNECT = "client_disconnect"
REASON_STREAM_CLOSED = "stream_closed_without_eos"
REASON_CHUNK_COMPLETE = "chunk_complete_without_eos"
REASON_MANUAL_ABORT = "manual_abort"
REASON_PROCESS_RESTART = "process_restart"
REASON_MISSING_HEAD = "missing_opus_head"
REASON_MISSING_TAGS = "missing_opus_tags"
REASON_RAW_MISSING = "raw_record_missing"

STOP_REASON_LABELS = {
    REASON_CLIENT_DISCONNECT: "上传连接中断（网络断开/客户端掉线）",
    REASON_STREAM_CLOSED: "上传流在收到 EOS 结束页之前关闭",
    REASON_CHUNK_COMPLETE: "分块上传完成，但流中没有 EOS 结束页",
    REASON_MANUAL_ABORT: "人工中止上传",
    REASON_PROCESS_RESTART: "服务强停重启，未结束的上传按中止处理",
    REASON_MISSING_HEAD: "缺少 OpusHead 标识头，整份不收",
    REASON_MISSING_TAGS: "缺少 OpusTags 注释头，整份不收",
    REASON_RAW_MISSING: "原始上传记录缺失",
}

ALL_REASON_LABELS = {**ogg.BAD_PAGE_REASONS, **STOP_REASON_LABELS}


class UploadRejected(Exception):
    """Raised internally when a bad page before the mandatory headers
    forces the whole call to be rejected."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_call_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(3)


def safe_call_id(cid: str) -> bool:
    return bool(cid) and len(cid) <= 64 and all(
        c.isalnum() or c in "-_." for c in cid
    ) and cid not in (".", "..")


def _initial_meta(cid: str, title: Optional[str]) -> dict[str, Any]:
    now = utc_now_iso()
    return {
        "id": cid,
        "title": title or f"通话 {cid}",
        "created_at": now,
        "updated_at": now,
        "finished_at": None,
        "status": STATUS_UPLOADING,
        # stream identity / headers
        "serial": None,
        "first_seq": None,
        "last_seq": None,
        "channels": None,
        "pre_skip": None,
        "input_sample_rate": None,
        "head_seen": False,
        "tags_seen": False,
        "eos_seen": False,
        # validation checkpoint
        "page_count": 0,
        "raw_bytes": 0,
        "valid_offset": 0,          # end offset of the last accepted page
        "checkpoint_granule": None,  # granule of last page completing a packet
        "duration_seconds": 0.0,
        "duration_ms": 0,
        # bad segments (skipped byte ranges), chronological
        "bad_segments": [],
        "bad_segment_count": 0,
        "open_bad_segment": False,
        # closure
        "abort_reason": None,
        "abort_message": None,
        "abort_offset": None,
        "bad_offset": None,
        "bad_page": None,
        "archive_bytes": None,
        "archive_sha256": None,
        "archive_eos_seq": None,
        "recovered": False,
        "meta_version": 2,
    }


class CallSession:
    def __init__(self, store: "CallStore", cid: str, meta: dict[str, Any],
                 dir_path: Path):
        self.store = store
        self.id = cid
        self.dir = dir_path
        self.raw_path = dir_path / "raw.ogg"
        self.archive_path = dir_path / "archive.ogg"
        self.meta_path = dir_path / "meta.json"
        self.meta: dict[str, Any] = meta
        self.lock = threading.RLock()
        self.parser = ogg.OggParser()
        self._raw_fd: Optional[int] = None
        self._last_meta_flush = 0.0
        self._meta_dirty = False
        # Backwards-compatible defaults for meta documents written by older
        # versions before a recovery re-scan rewrites them.
        self.meta.setdefault("bad_segments", [])
        self.meta.setdefault("bad_segment_count", len(self.meta["bad_segments"]))
        self.meta.setdefault("open_bad_segment", False)

    # ------------------------------------------------------------------ meta

    def write_meta_locked(self) -> None:
        self.meta["updated_at"] = utc_now_iso()
        self.meta["bad_segment_count"] = len(self.meta["bad_segments"])
        tmp = self.meta_path.with_name("meta.json.tmp")
        data = json.dumps(self.meta, ensure_ascii=False, indent=2).encode("utf-8")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.meta_path)
        self._meta_dirty = False
        self._last_meta_flush = time.monotonic()

    def maybe_flush_meta_locked(self, force: bool = False) -> None:
        if force or (self._meta_dirty and time.monotonic() - self._last_meta_flush >= 0.2):
            self.write_meta_locked()

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return json.loads(json.dumps(self.meta, ensure_ascii=False))

    def summary(self) -> dict[str, Any]:
        with self.lock:
            m = self.meta
            return {
                "id": m["id"],
                "title": m["title"],
                "status": m["status"],
                "created_at": m["created_at"],
                "updated_at": m["updated_at"],
                "finished_at": m["finished_at"],
                "duration_seconds": m["duration_seconds"],
                "duration_ms": m["duration_ms"],
                "raw_bytes": m["raw_bytes"],
                "valid_offset": m["valid_offset"],
                "page_count": m["page_count"],
                "head_seen": m["head_seen"],
                "tags_seen": m["tags_seen"],
                "eos_seen": m["eos_seen"],
                "bad_segment_count": m.get("bad_segment_count", len(m.get("bad_segments", []))),
                "open_bad_segment": bool(m.get("open_bad_segment", False)),
                "abort_reason": m["abort_reason"],
                "abort_reason_label": ALL_REASON_LABELS.get(m["abort_reason"]),
                "abort_offset": m["abort_offset"],
                "archive_ready": self.archive_path.exists() and m["status"] != STATUS_UPLOADING
                                  and m["status"] != STATUS_REJECTED,
            }

    # ----------------------------------------------------------------- raw IO

    def open_raw_for_append(self) -> None:
        with self.lock:
            if self._raw_fd is None:
                self._raw_fd = os.open(self.raw_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def close_raw_locked(self) -> None:
        if self._raw_fd is not None:
            try:
                os.close(self._raw_fd)
            except OSError:
                pass
            self._raw_fd = None

    def _write_raw_locked(self, chunk: bytes) -> None:
        if self._raw_fd is None:
            # Recovery-loaded session: open append if an upload somehow arrives.
            self._raw_fd = os.open(self.raw_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        mv = memoryview(chunk)
        while mv:
            written = os.write(self._raw_fd, mv)
            mv = mv[written:]
        self.meta["raw_bytes"] += len(chunk)

    # ------------------------------------------------------------- parsing

    def append_and_parse(self, chunk: bytes) -> None:
        """Append one network chunk to raw.ogg and feed the validator."""
        with self.lock:
            if self.meta["status"] != STATUS_UPLOADING:
                raise RuntimeError("call is already finalized")
            self._write_raw_locked(chunk)
            try:
                self.parser.feed(chunk, self._accept_page_locked,
                                 events=self._parser_event_locked)
            except UploadRejected:
                raise
            except ogg.OggBadPage as bad:
                # Resync window exhausted: legacy terminal bad-page handling.
                self._finalize_bad_page_locked(bad)
                raise
            self._meta_dirty = True
            self.maybe_flush_meta_locked()

    def _accept_page_locked(self, page: ogg.OggPage) -> None:
        m = self.meta
        m["page_count"] += 1
        m["last_seq"] = page.seq
        if m["serial"] is None:
            m["serial"] = page.serial
            m["first_seq"] = page.seq

        for prefix, _length in page.packets:
            head = ogg.parse_opus_head(prefix)
            if head is not None:
                m["head_seen"] = True
                m["channels"] = head["channels"]
                m["pre_skip"] = head["pre_skip"]
                m["input_sample_rate"] = head["input_sample_rate"]
            elif ogg.is_opus_tags(prefix):
                m["tags_seen"] = True

        if page.is_eos:
            m["eos_seen"] = True

        m["valid_offset"] = page.end_offset
        if page.completed_packets > 0 and page.granule >= 0:
            m["checkpoint_granule"] = page.granule
            # Lazily resolve the trailing granule of the currently open bad
            # segment (the first granule at/after the qualifying page).
            self._fill_open_segment_granule_locked(page.granule)

        self._update_duration_locked()
        self._meta_dirty = True

    def _parser_event_locked(self, kind: str, payload: dict[str, Any]) -> None:
        if kind == ogg.EVENT_BAD:
            self._on_bad_page_event_locked(payload)
        elif kind == ogg.EVENT_RECOVERY:
            self._on_recovery_event_locked(payload)
        elif kind == ogg.EVENT_GIVEUP:
            self._on_giveup_event_locked(payload)

    def _on_bad_page_event_locked(self, payload: dict[str, Any]) -> None:
        bad: ogg.OggBadPage = payload["bad"]
        m = self.meta
        # Mandatory headers must arrive intact: a bad page before both are
        # seen means the whole call is rejected (no playable archive).
        if not self._headers_complete_locked():
            missing = REASON_MISSING_HEAD if not m["head_seen"] else REASON_MISSING_TAGS
            message = (
                f"坏页（{ogg.BAD_PAGE_REASONS.get(bad.reason, bad.reason)}）出现在必要头之前，"
                f"且缺少 {'OpusHead' if not m['head_seen'] else 'OpusTags'}，整份不收。"
                f" 坏页偏移 {bad.offset}。")
            self._mark_rejected_locked(missing, message, bad=bad)
            raise UploadRejected(missing)

        before_granule = m["checkpoint_granule"]
        segment = {
            "index": len(m["bad_segments"]),
            "reason": bad.reason,
            "reason_label": ogg.BAD_PAGE_REASONS.get(bad.reason, bad.reason),
            "message": bad.message,
            "bad_page": dict(bad.details),
            "start_offset": bad.offset,
            "end_offset": None,           # filled by the recovery event
            "length_bytes": None,
            "granule_before": before_granule,
            "granule_after": None,
            "lost_samples": None,
            "lost_duration_seconds": None,
            "recovered": False,
            "closed": False,
        }
        m["bad_segments"].append(segment)
        m["open_bad_segment"] = True
        m["bad_offset"] = bad.offset
        self._meta_dirty = True
        # Persist promptly: a hard kill must not lose the bad-segment record.
        self.maybe_flush_meta_locked(force=True)

    def _on_recovery_event_locked(self, payload: dict[str, Any]) -> None:
        m = self.meta
        segment = m["bad_segments"][-1]
        page: ogg.OggPage = payload["page"]
        start = segment["start_offset"]
        end = payload["offset"]
        segment.update({
            "end_offset": end,
            "length_bytes": end - start,
            "recovered": True,
            "closed": True,
            "recovery_seq": payload["seq"],
            "recovery_serial": payload["serial"],
        })
        m["open_bad_segment"] = False
        # granule_after / lost duration are filled as soon as a page with a
        # valid granule arrives (the qualifying page itself may carry -1).
        if page.granule >= 0 and page.completed_packets > 0:
            self._fill_open_segment_granule_locked(page.granule)
        self._meta_dirty = True
        self.maybe_flush_meta_locked(force=True)

    def _on_giveup_event_locked(self, payload: dict[str, Any]) -> None:
        # The parser re-raises the original OggBadPage right after this event;
        # just make sure the bookkeeping reflects the unresolved window.
        m = self.meta
        if m["bad_segments"]:
            m["bad_segments"][-1]["window_exhausted"] = True
        m["open_bad_segment"] = True
        self._meta_dirty = True

    def _fill_open_segment_granule_locked(self, granule_after: int) -> None:
        m = self.meta
        for segment in reversed(m["bad_segments"]):
            if segment.get("granule_after") is not None:
                return
            if segment["granule_before"] is None or granule_after is None:
                segment["granule_after"] = granule_after
                continue
            lost = max(0, granule_after - segment["granule_before"])
            segment["granule_after"] = granule_after
            segment["lost_samples"] = lost
            segment["lost_duration_seconds"] = round(lost / 48000.0, 3)
            return

    def _update_duration_locked(self) -> None:
        m = self.meta
        dur = ogg.validated_duration_seconds(m["checkpoint_granule"], m["pre_skip"])
        m["duration_seconds"] = round(dur, 3)
        m["duration_ms"] = int(round(dur * 1000))

    # --------------------------------------------------------- good runs

    def _good_runs_locked(self) -> list[tuple[int, int]]:
        """Physical [start, end) byte ranges of raw.ogg that are playable.

        Accepted pages form one contiguous prefix per gap: every *closed* bad
        segment punches a hole; an open (unresolved) bad segment means nothing
        past its start has been accepted yet.
        """
        m = self.meta
        cut = int(m["valid_offset"] or 0)
        runs: list[tuple[int, int]] = []
        cursor = 0
        for segment in m["bad_segments"]:
            start = int(segment["start_offset"])
            if start >= cut:
                break
            if start > cursor:
                runs.append((cursor, start))
            end = segment["end_offset"]
            if end is None:
                # Open segment: no accepted bytes beyond the bad page.
                cursor = start
                break
            cursor = max(cursor, int(end))
        if cursor < cut:
            runs.append((cursor, cut))
        return [(s, e) for (s, e) in runs if e > s]

    def _good_bytes_locked(self) -> int:
        return sum(e - s for s, e in self._good_runs_locked())

    # ----------------------------------------------------------- archive

    def _eos_granule_locked(self) -> int:
        g = self.meta["checkpoint_granule"]
        return g if isinstance(g, int) and g >= 0 else 0

    def _next_eos_seq_locked(self) -> int:
        last = self.meta["last_seq"]
        return (last + 1) & 0xFFFFFFFF if isinstance(last, int) else 0

    def _copy_runs_and_eos_locked(self) -> int:
        """archive.ogg = all good runs verbatim (+ synthesized EOS if needed).

        When the accepted runs already end with the stream's real EOS page no
        extra page is synthesized; otherwise a 27-byte empty EOS closes the
        prefix so the archive is a complete playable file.
        """
        m = self.meta
        runs = self._good_runs_locked()
        serial = m["serial"]
        if serial is None:
            raise RuntimeError("cannot build archive without a serial")
        if m["eos_seen"]:
            eos = b""
            eos_seq = m["last_seq"]
        else:
            eos_seq = self._next_eos_seq_locked()
            eos = ogg.build_eos_page(serial, eos_seq, self._eos_granule_locked())

        tmp = self.archive_path.with_name("archive.ogg.tmp")
        h = hashlib.sha256()
        total = 0
        with open(self.raw_path, "rb") as src, open(tmp, "wb") as dst:
            for run_start, run_end in runs:
                src.seek(run_start)
                remaining = run_end - run_start
                while remaining > 0:
                    buf = src.read(min(CHUNK_COPY, remaining))
                    if not buf:
                        break
                    dst.write(buf)
                    h.update(buf)
                    total += len(buf)
                    remaining -= len(buf)
            if eos:
                dst.write(eos)
                h.update(eos)
                total += len(eos)
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp, self.archive_path)
        m["archive_bytes"] = total
        m["archive_sha256"] = h.hexdigest()
        m["archive_eos_seq"] = eos_seq
        return total

    def _copy_raw_as_archive_locked(self) -> int:
        """Normal completion without any bad segment: raw is the archive."""
        tmp = self.archive_path.with_name("archive.ogg.tmp")
        h = hashlib.sha256()
        total = 0
        with open(self.raw_path, "rb") as src, open(tmp, "wb") as dst:
            while True:
                buf = src.read(CHUNK_COPY)
                if not buf:
                    break
                dst.write(buf)
                h.update(buf)
                total += len(buf)
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp, self.archive_path)
        self.meta["archive_bytes"] = total
        self.meta["archive_sha256"] = h.hexdigest()
        self.meta["archive_eos_seq"] = self.meta["last_seq"]
        return total

    def _build_archive_locked(self) -> int:
        """Choose the right archive builder for the current state."""
        m = self.meta
        has_holes = bool(m["bad_segments"]) or m["valid_offset"] != m["raw_bytes"]
        if m["eos_seen"] and not has_holes and self.raw_path.exists():
            return self._copy_raw_as_archive_locked()
        return self._copy_runs_and_eos_locked()

    # --------------------------------------------------------- finalization

    def _headers_complete_locked(self) -> bool:
        return bool(self.meta["head_seen"] and self.meta["tags_seen"])

    def _mark_rejected_locked(self, reason: str, message: str,
                              bad: Optional[ogg.OggBadPage] = None) -> None:
        m = self.meta
        m["status"] = STATUS_REJECTED
        m["abort_reason"] = reason
        m["abort_reason_label"] = ALL_REASON_LABELS.get(reason, reason)
        m["abort_message"] = message
        m["finished_at"] = utc_now_iso()
        if bad is not None:
            m["bad_offset"] = bad.offset
            m["abort_offset"] = bad.offset
            m["bad_page"] = bad.details
        self.close_raw_locked()
        self.write_meta_locked()

    def _finalize_bad_page_locked(self, bad: ogg.OggBadPage) -> None:
        m = self.meta
        if m["status"] != STATUS_UPLOADING:
            return
        m["abort_reason"] = bad.reason
        m["abort_reason_label"] = bad.to_dict()["reason_label"]
        m["abort_message"] = bad.message
        m["bad_offset"] = bad.offset
        m["abort_offset"] = bad.offset
        m["bad_page"] = bad.details
        m["finished_at"] = utc_now_iso()
        self.close_raw_locked()

        if not self._headers_complete_locked():
            missing = REASON_MISSING_HEAD if not m["head_seen"] else REASON_MISSING_TAGS
            m["status"] = STATUS_REJECTED
            m["abort_reason"] = missing
            m["abort_reason_label"] = ALL_REASON_LABELS[missing]
            m["abort_message"] = (
                f"坏页（{ogg.BAD_PAGE_REASONS.get(bad.reason, bad.reason)}）出现在必要头之前，"
                f"且缺少 {'OpusHead' if not m['head_seen'] else 'OpusTags'}，整份不收。"
                f" 坏页偏移 {bad.offset}。")
            m["bad_page"] = bad.details
            self.write_meta_locked()
            return

        self._close_open_segment_on_termination_locked(bad)
        self._update_duration_locked()
        self._copy_runs_and_eos_locked()
        m["status"] = STATUS_ABORTED
        self.write_meta_locked()

    def _close_open_segment_on_termination_locked(
            self, bad: Optional[ogg.OggBadPage] = None) -> None:
        """Mark an unresolved bad segment at upload/give-up termination.

        The bad segment spans the bad page start through the end of the
        received bytes; there is no qualifying page, so the lost-duration
        granule difference cannot be computed.
        """
        m = self.meta
        if not m.get("open_bad_segment") and not (
                m["bad_segments"] and not m["bad_segments"][-1].get("closed")):
            return
        segment = m["bad_segments"][-1]
        raw_end = int(m["raw_bytes"])
        segment["end_offset"] = raw_end
        segment["length_bytes"] = raw_end - int(segment["start_offset"])
        segment["closed"] = True
        segment["recovered"] = False
        if bad is not None:
            segment["window_exhausted"] = True
        m["open_bad_segment"] = False

    def _finalize_eof_locked(self, reason: str, label_message: str) -> dict[str, Any]:
        m = self.meta
        self.close_raw_locked()
        if os.path.exists(self.raw_path):
            m["raw_bytes"] = max(m["raw_bytes"], os.path.getsize(self.raw_path))

        # A partially buffered trailing page can never be validated now that
        # the upload has ended: register it as a bad page / open bad segment.
        try:
            self.parser.flush_partial_at_eof(self._parser_event_locked)
        except UploadRejected:
            return self.snapshot()

        # A connection/EOF after the complete EOS stream arrived is a
        # finished recording.  If bad segments were skipped earlier the
        # materialized archive still excludes the bad bytes.
        if m["eos_seen"] and self._headers_complete_locked():
            self._close_open_segment_on_termination_locked()
            self._build_archive_locked()
            m["status"] = STATUS_COMPLETED
            m["finished_at"] = utc_now_iso()
            if m["bad_segments"]:
                m["abort_reason"] = None
                m["abort_message"] = None
                m["abort_offset"] = None
            self.write_meta_locked()
            return self.snapshot()

        if not self._headers_complete_locked():
            missing = REASON_MISSING_HEAD if not m["head_seen"] else REASON_MISSING_TAGS
            self._mark_rejected_locked(
                missing,
                f"上传结束时缺少 {'OpusHead 标识头' if missing == REASON_MISSING_HEAD else 'OpusTags 注释头'}，"
                "整份不收。")
            return self.snapshot()

        # If the parser was still scanning for a qualified page, the original
        # bad page reason/offset governs the abort.
        open_seg = m["bad_segments"] and not m["bad_segments"][-1].get("closed", True)
        if open_seg:
            seg = m["bad_segments"][-1]
            m["abort_reason"] = seg["reason"]
            m["abort_reason_label"] = seg.get("reason_label") or \
                ALL_REASON_LABELS.get(seg["reason"], seg["reason"])
            m["abort_message"] = (
                f"{seg.get('message') or seg['reason']}；上传在坏页恢复窗口内结束，"
                "未等到合格页，按原规则以该坏页中止存档。")
            m["abort_offset"] = seg["start_offset"]
            m["bad_offset"] = seg["start_offset"]
        else:
            m["abort_reason"] = reason
            m["abort_reason_label"] = ALL_REASON_LABELS.get(reason, reason)
            m["abort_message"] = label_message
            m["abort_offset"] = m["raw_bytes"]

        m["status"] = STATUS_ABORTED
        m["finished_at"] = utc_now_iso()
        self._close_open_segment_on_termination_locked()
        self._update_duration_locked()
        self._copy_runs_and_eos_locked()
        self.write_meta_locked()
        return self.snapshot()

    def finalize_after_eof(self, reason: str = REASON_STREAM_CLOSED) -> dict[str, Any]:
        """Called when the request body ends (clean EOF or chunk complete)."""
        with self.lock:
            m = self.meta
            if m["status"] != STATUS_UPLOADING:
                return self.snapshot()
            return self._finalize_eof_locked(reason, ALL_REASON_LABELS.get(reason, reason))

    def finalize_disconnect(self) -> dict[str, Any]:
        """Called when reading the request body raises (client gone / reset)."""
        with self.lock:
            m = self.meta
            if m["status"] != STATUS_UPLOADING:
                return self.snapshot()
            return self._finalize_eof_locked(
                REASON_CLIENT_DISCONNECT,
                ALL_REASON_LABELS[REASON_CLIENT_DISCONNECT])

    def finalize_manual_abort(self) -> dict[str, Any]:
        with self.lock:
            m = self.meta
            if m["status"] != STATUS_UPLOADING:
                return self.snapshot()
            if not self._headers_complete_locked():
                self.close_raw_locked()
                if os.path.exists(self.raw_path):
                    m["raw_bytes"] = max(m["raw_bytes"], os.path.getsize(self.raw_path))
                missing = REASON_MISSING_HEAD if not m["head_seen"] else REASON_MISSING_TAGS
                self._mark_rejected_locked(
                    missing,
                    f"人工中止时缺少 "
                    f"{'OpusHead 标识头' if missing == REASON_MISSING_HEAD else 'OpusTags 注释头'}，整份不收。")
                return self.snapshot()
            return self._finalize_eof_locked(
                REASON_MANUAL_ABORT,
                ALL_REASON_LABELS[REASON_MANUAL_ABORT])

    # ------------------------------------------------------------ recovery

    def _reset_validation_locked(self) -> None:
        for key, default in (
            ("serial", None), ("first_seq", None), ("last_seq", None),
            ("channels", None), ("pre_skip", None), ("input_sample_rate", None),
            ("head_seen", False), ("tags_seen", False), ("eos_seen", False),
            ("page_count", 0), ("valid_offset", 0),
            ("checkpoint_granule", None), ("duration_seconds", 0.0),
            ("duration_ms", 0), ("bad_segments", []), ("bad_segment_count", 0),
            ("open_bad_segment", False),
            ("abort_reason", None), ("abort_message", None),
            ("abort_reason_label", None), ("abort_offset", None),
            ("bad_offset", None), ("bad_page", None),
            ("archive_bytes", None), ("archive_sha256", None),
            ("archive_eos_seq", None),
        ):
            self.meta[key] = default
        self.meta["recovered"] = True
        self.parser = ogg.OggParser()

    def recover_after_restart(self) -> None:
        """Re-scan raw.ogg and close a session left in 'uploading'."""
        with self.lock:
            m = self.meta
            if m["status"] != STATUS_UPLOADING:
                self._ensure_archive_locked()
                return

            if not self.raw_path.exists():
                self._mark_rejected_locked(
                    REASON_RAW_MISSING,
                    "重启后找不到原始上传记录 raw.ogg，无法恢复已校验内容。")
                return

            self._reset_validation_locked()
            size = self.raw_path.stat().st_size
            m["raw_bytes"] = size
            bad: Optional[ogg.OggBadPage] = None
            rejected: Optional[UploadRejected] = None
            try:
                with open(self.raw_path, "rb") as src:
                    while True:
                        chunk = src.read(1 << 20)
                        if not chunk:
                            break
                        self.parser.feed(chunk, self._accept_page_locked,
                                         events=self._parser_event_locked)
            except ogg.OggBadPage as bp:
                bad = bp
            except UploadRejected as rej:
                rejected = rej

            if rejected is not None:
                # _mark_rejected_locked already finalized the call.
                return
            if bad is not None:
                self._finalize_bad_page_locked(bad)
                return

            # Clean EOF of the spool file (process was killed mid-upload or
            # the writer ended without a finalization record).
            if m["eos_seen"] and self._headers_complete_locked():
                self._close_open_segment_on_termination_locked()
                self._build_archive_locked()
                m["status"] = STATUS_COMPLETED
                m["finished_at"] = utc_now_iso()
                self.write_meta_locked()
                return

            if not self._headers_complete_locked():
                missing = REASON_MISSING_HEAD if not m["head_seen"] else REASON_MISSING_TAGS
                self._mark_rejected_locked(
                    missing,
                    f"重启恢复时发现缺少 "
                    f"{'OpusHead 标识头' if missing == REASON_MISSING_HEAD else 'OpusTags 注释头'}，整份不收。")
                return

            m["status"] = STATUS_ABORTED
            m["abort_reason"] = REASON_PROCESS_RESTART
            m["abort_reason_label"] = ALL_REASON_LABELS[REASON_PROCESS_RESTART]
            m["abort_message"] = ALL_REASON_LABELS[REASON_PROCESS_RESTART]
            m["abort_offset"] = size
            m["finished_at"] = utc_now_iso()
            self._close_open_segment_on_termination_locked()
            self._update_duration_locked()
            self._copy_runs_and_eos_locked()
            self.write_meta_locked()

    def _ensure_archive_locked(self) -> None:
        """Rebuild a missing archive for an already-terminal session."""
        m = self.meta
        tmp = self.archive_path.with_name("archive.ogg.tmp")
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
        if self.archive_path.exists():
            return
        if not self.raw_path.exists():
            return
        if m["status"] == STATUS_COMPLETED and not m.get("bad_segments"):
            self._copy_raw_as_archive_locked()
            self.write_meta_locked()
        elif m["status"] in (STATUS_COMPLETED, STATUS_ABORTED) and \
                m["head_seen"] and m["tags_seen"] and m["serial"] is not None:
            self._copy_runs_and_eos_locked()
            self.write_meta_locked()

    # -------------------------------------------------------- audio view

    def audio_view(self) -> Optional[dict[str, Any]]:
        """Snapshot a streamable playable view at request start.

        The playable bytes are the accepted good runs of raw.ogg (bad
        segments excluded) plus a freshly synthesized EOS page.  The run
        table, cutoff and EOS parameters are captured now so later uploads or
        finalization cannot change this response.
        """
        with self.lock:
            m = self.meta
            if m["status"] == STATUS_REJECTED:
                return {"available": False, "reason": m["abort_reason"], "meta": dict(m)}

            if m["status"] == STATUS_UPLOADING:
                if not m["head_seen"] or m["serial"] is None:
                    return {"available": False, "reason": "headers_not_ready", "meta": dict(m)}
                runs = self._good_runs_locked()
                good_bytes = sum(e - s for s, e in runs)
                if m["eos_seen"]:
                    # The real EOS page is already inside the good runs.
                    eos = b""
                else:
                    eos = ogg.build_eos_page(
                        m["serial"], self._next_eos_seq_locked(),
                        self._eos_granule_locked())
                return {
                    "available": True,
                    "kind": "virtual",
                    "raw_path": str(self.raw_path),
                    "runs": runs,
                    "good_bytes": good_bytes,
                    "cut": int(m["valid_offset"] or 0),
                    "eos": eos,
                    "total": good_bytes + len(eos),
                    "partial": True,
                    "duration_seconds": m["duration_seconds"],
                    "meta": json.loads(json.dumps(m, ensure_ascii=False)),
                    "filename": f"call-{self.id}-partial.ogg",
                }

            # Terminal accepted session: serve the materialized archive.
            if self.archive_path.exists():
                return {
                    "available": True,
                    "kind": "file",
                    "path": str(self.archive_path),
                    "total": self.archive_path.stat().st_size,
                    "partial": m["status"] == STATUS_ABORTED,
                    "duration_seconds": m["duration_seconds"],
                    "meta": json.loads(json.dumps(m, ensure_ascii=False)),
                    "filename": f"call-{self.id}.ogg",
                }
            return {"available": False, "reason": "archive_missing", "meta": dict(m)}


class CallStore:
    def __init__(self, data_dir: str | os.PathLike[str]):
        self.data_dir = Path(data_dir)
        self.calls_dir = self.data_dir / "calls"
        self.calls_dir.mkdir(parents=True, exist_ok=True)
        self._registry_lock = threading.RLock()
        self._calls: dict[str, CallSession] = {}
        # Pinned playback/download snapshots: tiny metadata only (a virtual
        # view references raw.ogg + a 27-byte EOS page); no audio bytes.
        self._snapshots: dict[str, dict[str, Any]] = {}
        self._snap_lock = threading.Lock()
        self._load_and_recover()

    # ------------------------------------------------------------ snapshots

    def create_snapshot(self, cid: str) -> Optional[tuple[str, dict[str, Any]]]:
        session = self.get(cid)
        if session is None:
            return None
        view = session.audio_view()
        if view is None or not view.get("available"):
            return None
        sid = secrets.token_hex(8)
        with self._snap_lock:
            self._snapshots[sid] = view
            if len(self._snapshots) > 256:
                for old in list(self._snapshots)[:-256]:
                    self._snapshots.pop(old, None)
        return sid, view

    def get_snapshot(self, sid: str) -> Optional[dict[str, Any]]:
        with self._snap_lock:
            return self._snapshots.get(sid)

    # ------------------------------------------------------------ registry

    def create_call(self, title: Optional[str] = None, cid: Optional[str] = None) -> CallSession:
        if cid is not None:
            cid = cid.strip()
            if not safe_call_id(cid):
                raise ValueError("invalid call id")
        else:
            cid = new_call_id()
        with self._registry_lock:
            if cid in self._calls or (self.calls_dir / cid).exists():
                raise ValueError(f"call {cid} already exists")
            d = self.calls_dir / cid
            d.mkdir(parents=True, exist_ok=True)
            meta = _initial_meta(cid, title)
            session = CallSession(self, cid, meta, d)
            session.write_meta_locked()
            session.open_raw_for_append()
            self._calls[cid] = session
            return session

    def get(self, cid: str) -> Optional[CallSession]:
        with self._registry_lock:
            return self._calls.get(cid)

    def require(self, cid: str) -> CallSession:
        s = self.get(cid)
        if s is None:
            raise KeyError(cid)
        return s

    def list_summaries(self) -> list[dict[str, Any]]:
        with self._registry_lock:
            sessions = list(self._calls.values())
        items = [s.summary() for s in sessions]
        items.sort(key=lambda x: x["created_at"], reverse=True)
        return items

    # ------------------------------------------------------------ startup

    def _load_and_recover(self) -> None:
        for d in sorted(self.calls_dir.iterdir()):
            if not d.is_dir():
                continue
            meta_path = d / "meta.json"
            if not meta_path.exists():
                continue
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                continue
            cid = meta.get("id") or d.name
            if not safe_call_id(cid):
                continue
            session = CallSession(self, cid, meta, d)
            self._calls[cid] = session
            # Recovery may re-scan a potentially long raw file; run it
            # synchronously so the first request sees consistent state.
            session.recover_after_restart()

    def stats(self) -> dict[str, Any]:
        with self._registry_lock:
            n = len(self._calls)
            uploading = sum(1 for s in self._calls.values()
                            if s.meta.get("status") == STATUS_UPLOADING)
        return {"calls": n, "uploading": uploading, "data_dir": str(self.data_dir)}
