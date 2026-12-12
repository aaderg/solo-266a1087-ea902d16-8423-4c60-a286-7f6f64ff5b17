"""Streaming Ogg/Opus page validation, bad-segment skipping and closure helpers.

Implements the subset of the Ogg container (RFC 3533) and Ogg Opus
(RFC 7845) rules needed by the recording archive service:

* incremental, bounded-memory page framing (one page <= 65307 bytes);
* Ogg page CRC verification (poly 0x04c11db7, table driven);
* capture-pattern / version checks;
* serial-number and page-sequence continuity checks;
* **bad-segment resync**: after a bad page the parser scans forward (up to
  1 MiB of stream bytes) for the first *qualified* page instead of killing
  the whole upload.  A qualified page has a correct CRC, the call's serial,
  and a page sequence greater than the last accepted page; retransmitted
  old pages and pages of other logical streams do not qualify.  A page that
  is itself intact but merely skips sequence numbers qualifies directly;
* OpusHead / OpusTags packet detection and pre-skip extraction;
* granule based validated duration at 48 kHz minus pre-skip;
* synthesis of a valid End-Of-Stream page used to close an archive.

The parser never retains audio packets: it only keeps the first 16
bytes of the packet currently being reassembled for header detection.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

OGG_MAGIC = b"OggS"
OGG_VERSION = 0
HEADER_LEN = 27
MAX_SEGMENTS = 255
MAX_PAGE_DATA = MAX_SEGMENTS * 255  # 65025
MAX_PAGE_BYTES = HEADER_LEN + MAX_SEGMENTS + MAX_PAGE_DATA  # 65307

FLAG_CONTINUATION = 0x01
FLAG_BOS = 0x02
FLAG_EOS = 0x04

GRANULE_UNKNOWN = -(1 << 64)  # two's complement -1

#: Maximum stream distance (bytes) between a bad page and the start of the
#: next qualified page before the call is aborted the legacy way.
RESYNC_WINDOW = 1 << 20  # 1 MiB


# ---------------------------------------------------------------------------
# Ogg CRC (RFC 3533): polynomial 0x04c11db7, MSB-first, init 0, no final xor
# ---------------------------------------------------------------------------

def _build_crc_table() -> list[int]:
    table = [0] * 256
    for i in range(256):
        crc = i << 24
        for _ in range(8):
            if crc & 0x80000000:
                crc = ((crc << 1) ^ 0x04C11DB7) & 0xFFFFFFFF
            else:
                crc = (crc << 1) & 0xFFFFFFFF
        table[i] = crc
    return table


CRC_TABLE = _build_crc_table()


def ogg_crc(data: bytes | bytearray) -> int:
    crc = 0
    table = CRC_TABLE
    for b in data:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ table[((crc >> 24) ^ b) & 0xFF]
    return crc


def ogg_crc_bitwise(data: bytes) -> int:
    """Reference implementation, used by tests to cross-check the table."""
    crc = 0
    for b in data:
        crc ^= b << 24
        for _ in range(8):
            if crc & 0x80000000:
                crc = ((crc << 1) ^ 0x04C11DB7) & 0xFFFFFFFF
            else:
                crc = (crc << 1) & 0xFFFFFFFF
    return crc


# ---------------------------------------------------------------------------
# Bad page error
# ---------------------------------------------------------------------------

REASON_CRC = "bad_page_crc"
REASON_MAGIC = "bad_page_magic"
REASON_VERSION = "bad_page_version"
REASON_SEQ = "bad_page_seq"
REASON_SERIAL = "bad_page_serial"

BAD_PAGE_REASONS = {
    REASON_CRC: "Ogg 页校验和（CRC）错误",
    REASON_MAGIC: "Ogg 页魔数（OggS）错误",
    REASON_VERSION: "Ogg 页版本号错误",
    REASON_SEQ: "Ogg 页序号跳号",
    REASON_SERIAL: "Ogg 流序列号不符",
}


class OggBadPage(Exception):
    """Raised when a framed Ogg page fails validation."""

    def __init__(self, reason: str, offset: int, message: str,
                 details: Optional[dict] = None, frame_len: Optional[int] = None):
        super().__init__(message)
        self.reason = reason
        self.offset = offset          # absolute byte offset of the page start
        self.message = message
        self.details = details or {}
        self.frame_len = frame_len

    def to_dict(self) -> dict:
        d = {
            "reason": self.reason,
            "reason_label": BAD_PAGE_REASONS.get(self.reason, self.reason),
            "offset": self.offset,
            "message": self.message,
        }
        if self.details:
            d["details"] = self.details
        return d


# ---------------------------------------------------------------------------
# Page representation
# ---------------------------------------------------------------------------

@dataclass
class OggPage:
    offset: int                 # absolute offset of page start in the stream
    end_offset: int             # absolute offset just past the page
    version: int
    header_type: int
    granule: int                 # signed 64-bit
    serial: int
    seq: int
    crc_stored: int
    crc_calc: int
    segment_table: bytes
    frame: bytes                 # full page bytes (header + table + data)
    packets: list[tuple[bytes, int]] = field(default_factory=list)
    # (prefix up to 16 bytes, total packet length) for packets completing here
    completed_packets: int = 0
    ends_at_boundary: bool = True

    @property
    def is_bos(self) -> bool:
        return bool(self.header_type & FLAG_BOS)

    @property
    def is_eos(self) -> bool:
        return bool(self.header_type & FLAG_EOS)

    @property
    def is_continuation(self) -> bool:
        return bool(self.header_type & FLAG_CONTINUATION)


# ---------------------------------------------------------------------------
# Frame-level validation (shared by normal framing and resync scanning)
# ---------------------------------------------------------------------------

def _declared_frame_len_at(frame: bytes) -> tuple[int, bytes]:
    nseg = frame[26]
    seg_table = bytes(frame[27:27 + nseg])
    return HEADER_LEN + nseg + sum(seg_table), seg_table


def validate_frame(frame: bytes, offset: int, expected_serial: Optional[int],
                   min_seq: Optional[int]) -> OggPage:
    """Validate one fully buffered Ogg frame.

    A page qualifies when its CRC is correct, its serial matches the call's
    stream and its page sequence is greater than the last accepted page.
    A page that is intact but merely skips sequence numbers therefore
    qualifies directly; retransmitted/old pages (seq <= last accepted) are
    rejected so they never restart or duplicate a bad segment.

    Raises :class:`OggBadPage` on the first failed check.
    """
    frame_len = len(frame)
    if frame[0:4] != OGG_MAGIC:
        raise OggBadPage(
            REASON_MAGIC, offset,
            f"bad capture pattern {frame[0:4]!r} (expected b'OggS')",
            {"actual_magic": frame[0:4].hex(), "declared_length": frame_len},
            frame_len=frame_len)

    version = frame[4]
    if version != OGG_VERSION:
        raise OggBadPage(
            REASON_VERSION, offset,
            f"unsupported Ogg version {version} (expected 0)",
            {"actual_version": version}, frame_len=frame_len)

    header_type = frame[5]
    granule = struct.unpack_from("<q", frame, 6)[0]
    serial = struct.unpack_from("<I", frame, 14)[0]
    seq = struct.unpack_from("<I", frame, 18)[0]
    crc_stored = struct.unpack_from("<I", frame, 22)[0]

    zeroed = bytearray(frame)
    struct.pack_into("<I", zeroed, 22, 0)
    crc_calc = ogg_crc(zeroed)
    if crc_calc != crc_stored:
        raise OggBadPage(
            REASON_CRC, offset,
            f"CRC mismatch at page offset {offset}: stored 0x{crc_stored:08x} "
            f"calculated 0x{crc_calc:08x}",
            {"stored_crc": f"0x{crc_stored:08x}",
             "calculated_crc": f"0x{crc_calc:08x}",
             "serial": serial, "seq": seq},
            frame_len=frame_len)

    if expected_serial is not None and serial != expected_serial:
        raise OggBadPage(
            REASON_SERIAL, offset,
            f"serial mismatch at page offset {offset}: page serial "
            f"0x{serial:08x} differs from stream serial 0x{expected_serial:08x}",
            {"actual_serial": f"0x{serial:08x}",
             "expected_serial": f"0x{expected_serial:08x}",
             "seq": seq},
            frame_len=frame_len)

    if min_seq is not None and (seq - min_seq) & 0xFFFFFFFF >= 0x80000000:
        # seq <= last accepted (mod 2^32): retransmitted/duplicate old page.
        raise OggBadPage(
            REASON_SEQ, offset,
            f"stale page sequence at offset {offset}: got seq {seq}, "
            f"last accepted {min_seq}",
            {"actual_seq": seq, "expected_seq_gt": min_seq,
             "last_seq": min_seq},
            frame_len=frame_len)

    _frame_len, seg_table = _declared_frame_len_at(frame)
    return OggPage(
        offset=offset,
        end_offset=offset + frame_len,
        version=version,
        header_type=header_type,
        granule=granule,
        serial=serial,
        seq=seq,
        crc_stored=crc_stored,
        crc_calc=crc_calc,
        segment_table=seg_table,
        frame=frame,
        ends_at_boundary=(len(seg_table) == 0 or seg_table[-1] < 255),
    )


# ---------------------------------------------------------------------------
# Incremental parser with bad-segment resync
# ---------------------------------------------------------------------------

# Parser modes
MODE_NORMAL = "normal"
MODE_RESYNC = "resync"

# Resync event kinds delivered to the store callback
EVENT_BAD = "bad"             # a bad page was found; resync window starts
EVENT_RECOVERY = "recovery"   # a qualified page resumed the stream
EVENT_GIVEUP = "giveup"       # no qualified page within the 1 MiB window


class OggParser:
    """Push parser with bad-page skipping.

    Feed arbitrary byte chunks via :meth:`feed`.  Every fully framed and
    validated page is handed to ``accept`` exactly as before.  Validation
    events (bad page / recovery / give-up) are reported through ``events``.

    Normal framing accepts any intact page whose seq is greater than the
    last accepted seq (an intact page that merely skips seq numbers is
    qualified, not bad).  When a page fails any check the parser enters
    resync mode: it scans the next :data:`RESYNC_WINDOW` bytes for the first
    qualified page (correct CRC, matching serial, seq greater than the last
    accepted).  The bytes from the bad page start up to (but not including)
    that qualified page form the bad segment.  If no qualified page is found
    in the window, the original bad page error is re-raised and the session
    becomes terminal.
    """

    def __init__(self, resync_window: int = RESYNC_WINDOW):
        self._buf = bytearray()
        self._base = 0             # absolute stream offset of buf[0]
        self.serial: Optional[int] = None
        self.last_seq: Optional[int] = None
        # packet reassembly state (only the first 16 bytes are retained)
        self._pkt_prefix = bytearray()
        self._pkt_len = 0
        # resync state
        self.mode: str = MODE_NORMAL
        self.resync_window = resync_window
        self.resync_start: Optional[int] = None   # bad page start offset
        self.resync_bad: Optional[OggBadPage] = None
        self._scan_pos = 0                       # next candidate re-examine cursor
        self._scan_high = 0                      # highest offset ever scanned
        self._terminal = False                  # give-up: feed must stop

    # -- public API ---------------------------------------------------------

    def feed(self, data: bytes | bytearray,
             accept: Callable[[OggPage], None],
             events: Optional[Callable[[str, dict[str, Any]], None]] = None) -> None:
        if self._terminal:
            raise RuntimeError("parser is terminal after an unresolved bad page")
        if data:
            self._buf.extend(data)
        if self.mode == MODE_NORMAL:
            self._feed_normal(accept, events)
            return
        # Resync: detect window give-up before scanning the newly buffered
        # bytes (the previous feed may have scanned past the limit).
        if self.resync_start is not None and \
                self._scan_high >= self.resync_start + self.resync_window + 1:
            self._give_up(events)
            return
        self._feed_resync(accept, events)

    def buffered_bytes(self) -> int:
        return len(self._buf)

    def flush_partial_at_eof(self,
                             events: Optional[Callable[[str, dict[str, Any]], None]]
                             ) -> Optional[OggBadPage]:
        """Treat any buffered, never-validated trailing bytes at upload EOF.

        A page whose capture pattern arrived but whose frame could not be
        completed/validated before the stream ended is unplayable and is
        recorded as a bad page at its start offset (the store then aborts the
        legacy way because no qualified page can ever follow).  Returns the
        synthetic bad page, or ``None`` when nothing is buffered.
        """
        if self._terminal:
            return None
        if self.mode == MODE_RESYNC:
            # Already inside a bad segment; the store handles its closure.
            return None
        if not self._buf:
            return None
        offset = self._base
        frame_head = bytes(self._buf[:min(len(self._buf), HEADER_LEN)])
        if frame_head[:4] == OGG_MAGIC:
            reason = REASON_CRC
            message = (f"incomplete trailing page at offset {offset}: the "
                       "upload ended before the page frame could be validated")
            details = {"incomplete": True, "buffered_length": len(self._buf)}
        else:
            reason = REASON_MAGIC
            message = (f"trailing bytes at offset {offset} do not begin with "
                       "an OggS capture pattern and no complete page follows")
            details = {"actual_magic": frame_head[:4].hex(),
                       "buffered_length": len(self._buf)}
        bad = OggBadPage(reason, offset, message, details)
        self._enter_resync(bad, events)
        return bad

    @property
    def in_resync(self) -> bool:
        return self.mode == MODE_RESYNC

    # -- normal framing -----------------------------------------------------

    def _feed_normal(self, accept: Callable[[OggPage], None],
                     events: Optional[Callable[[str, dict[str, Any]], None]]) -> None:
        while True:
            if len(self._buf) < HEADER_LEN:
                return
            frame_len, _nseg, _seg = self._declared_frame_len()
            if frame_len > MAX_PAGE_BYTES:
                bad = OggBadPage(
                    REASON_MAGIC, self._base,
                    f"declared page length {frame_len} exceeds maximum {MAX_PAGE_BYTES}",
                    {"declared_length": frame_len}, frame_len=frame_len)
                self._enter_resync(bad, events)
                self._feed_resync(accept, events)
                return
            if len(self._buf) < frame_len:
                return  # wait for more bytes

            frame = bytes(self._buf[:frame_len])
            start = self._base
            try:
                page = validate_frame(frame, start, self.serial,
                                      self.last_seq)
            except OggBadPage as bad:
                # Keep the bad frame in the buffer: its bytes belong to the
                # bad segment and must remain in raw.ogg as evidence.
                self._enter_resync(bad, events)
                self._feed_resync(accept, events)
                return

            if self.serial is None:
                self.serial = page.serial
            self.last_seq = page.seq
            del self._buf[:frame_len]
            self._base += frame_len
            self._scan_packets(page)
            accept(page)

    def _declared_frame_len(self) -> tuple[int, int, bytes]:
        nseg = self._buf[26]
        seg_table = bytes(self._buf[27:27 + nseg])
        return HEADER_LEN + nseg + sum(seg_table), nseg, seg_table

    # -- resync scanning ----------------------------------------------------

    def _enter_resync(self, bad: OggBadPage,
                      events: Optional[Callable[[str, dict[str, Any]], None]]) -> None:
        self.mode = MODE_RESYNC
        self.resync_start = bad.offset
        self.resync_bad = bad
        self._scan_pos = bad.offset
        self._scan_high = bad.offset
        # A packet may have been split across the bad page; restart packet
        # reassembly at the first clean boundary after recovery.
        self._pkt_prefix.clear()
        self._pkt_len = 0
        if events is not None:
            events(EVENT_BAD, {
                "bad": bad,
                "offset": bad.offset,
                "reason": bad.reason,
                "message": bad.message,
                "details": dict(bad.details),
                "frame_len": bad.frame_len,
            })

    def _feed_resync(self, accept: Callable[[OggPage], None],
                     events: Optional[Callable[[str, dict[str, Any]], None]]) -> None:
        # The resync buffer is bounded naturally: once the scanned window
        # exceeds resync_window the parser gives up (terminal), so it can
        # never accumulate more than the 1 MiB window plus the page currently
        # being framed.  No trimming is needed and the bad page bytes stay
        # addressable for the segment's [start, end) offsets.
        limit = self.resync_start + self.resync_window + 1
        while True:
            if self._scan_high >= limit:
                self._give_up(events)
                return  # raises OggBadPage

            buf_end = self._base + len(self._buf)
            if self._scan_pos >= buf_end:
                return  # wait for more upload bytes

            idx = self._scan_pos - self._base
            if idx < len(self._buf) and self._buf[idx:idx + 4] == OGG_MAGIC:
                magic_idx = idx
            else:
                magic_idx = self._buf.find(OGG_MAGIC, idx)
            if magic_idx < 0:
                # No complete magic in the rest of the buffer.  Advance the
                # high-water mark, but park the re-examine cursor on a possible
                # partial trailing magic ("O"/"Og"/"Ogg") so it is reconsidered
                # once more bytes arrive instead of being skipped.
                self._scan_high = max(self._scan_high, buf_end)
                partial = self._partial_magic_suffix(idx)
                self._scan_pos = buf_end - partial
                if self._scan_high >= limit:
                    self._give_up(events)
                return

            cand = self._base + magic_idx
            self._scan_high = max(self._scan_high, cand)
            if cand >= limit:
                # A magic starting beyond the window cannot qualify.
                self._scan_pos = cand + 1
                continue

            if buf_end - cand < HEADER_LEN:
                self._scan_pos = cand  # park; header still arriving
                return

            nseg = self._buf[magic_idx + 26]
            if buf_end - cand < HEADER_LEN + nseg:
                self._scan_pos = cand  # segment table still arriving
                return

            frame_len = self._declared_len_at(cand)
            if frame_len > MAX_PAGE_BYTES:
                # Bogus segment table; this cannot be a real page start.
                self._scan_pos = cand + 1
                continue
            if buf_end - cand < frame_len:
                self._scan_pos = cand  # whole frame still arriving
                return

            frame = bytes(self._buf[magic_idx:magic_idx + frame_len])
            try:
                page = validate_frame(frame, cand, self.serial,
                                      self.last_seq)
            except OggBadPage:
                # CRC/magic/version/serial/stale-seq failure: not qualified,
                # scan on from the byte after this candidate start.
                self._scan_pos = cand + 1
                self._scan_high = max(self._scan_high, cand + 1)
                continue

            # Qualified page found.  Drop every buffered byte before it (the
            # bad segment stays in raw.ogg on disk; only the parser buffer is
            # trimmed) and resume normal framing there.
            del self._buf[:magic_idx]
            self._base = cand
            self._scan_pos = cand
            self._scan_high = cand
            if self.serial is None:
                self.serial = page.serial
            self.last_seq = page.seq
            self.mode = MODE_NORMAL
            self.resync_start = None
            self.resync_bad = None
            if events is not None:
                events(EVENT_RECOVERY, {
                    "page": page,
                    "offset": cand,
                    "end_offset": page.end_offset,
                    "seq": page.seq,
                    "serial": page.serial,
                    "granule": page.granule,
                })
            # Remove the qualified frame from the buffer, then accept it and
            # continue normal framing with any remaining bytes.
            del self._buf[:frame_len]
            self._base += frame_len
            self._scan_packets(page)
            accept(page)
            self._feed_normal(accept, events)
            return

    def _declared_len_at(self, abs_offset: int) -> int:
        idx = abs_offset - self._base
        nseg = self._buf[idx + 26]
        total = HEADER_LEN + nseg
        for k in range(nseg):
            total += self._buf[idx + 27 + k]
        return total

    def _partial_magic_suffix(self, start: int) -> int:
        """Length (0..3) of a trailing partial OggS magic in the buffer."""
        tail = bytes(self._buf[start:])
        for k in range(min(3, len(tail)), 0, -1):
            if OGG_MAGIC[:k] == tail[-k:]:
                return k
        return 0

    def _give_up(self,
                 events: Optional[Callable[[str, dict[str, Any]], None]]) -> None:
        bad = self.resync_bad
        start = self.resync_start
        if events is not None and bad is not None:
            events(EVENT_GIVEUP, {
                "bad": bad,
                "offset": start,
                "reason": bad.reason,
                "message": bad.message,
                "details": dict(bad.details),
                "frame_len": bad.frame_len,
                "window": self.resync_window,
            })
        # Stay terminal: keep resync state and mark the parser dead so the
        # exception propagates out of feed() instead of being re-caught by
        # normal framing (which would open a brand-new resync on the junk).
        self.mode = MODE_RESYNC
        self._terminal = True
        self.resync_start = None
        self.resync_bad = None
        assert bad is not None
        raise bad

    # -- lacing / packet scan ----------------------------------------------

    def _scan_packets(self, page: OggPage) -> None:
        """Walk lacing values and report packets completing on this page.

        Only the first 16 bytes of each packet are retained (enough for the
        OpusHead/OpusTags magic and fixed header fields).  A page carrying the
        continuation flag after resync starts a fresh packet: any lacing up to
        the first terminating value is the tail of the packet destroyed by
        the bad segment and is discarded from header detection.
        """
        frame = page.frame
        data_off = HEADER_LEN + len(page.segment_table)
        dpos = data_off
        prefix = self._pkt_prefix
        plen = self._pkt_len

        if page.is_continuation and not prefix and not plen:
            # Resumed mid-packet after a bad segment: swallow the dangling
            # remainder until the first lacing value < 255.
            for lv in page.segment_table:
                dpos += lv
                if lv < 255:
                    break
            self._pkt_prefix = prefix
            self._pkt_len = plen
            return

        for lv in page.segment_table:
            seg = frame[dpos:dpos + lv]
            dpos += lv
            plen += lv
            if len(prefix) < 16:
                take = min(16 - len(prefix), lv)
                if take > 0:
                    prefix.extend(seg[:take])
            if lv < 255:
                # A lacing value below 255 terminates the packet.
                page.packets.append((bytes(prefix), plen))
                page.completed_packets += 1
                prefix.clear()
                plen = 0

        self._pkt_prefix = prefix
        self._pkt_len = plen


# ---------------------------------------------------------------------------
# Opus header helpers
# ---------------------------------------------------------------------------

def parse_opus_head(prefix: bytes) -> Optional[dict]:
    """Extract OpusHead fields from the first >=16 bytes of the packet."""
    if len(prefix) < 16 or prefix[:8] != b"OpusHead":
        return None
    version = prefix[8]
    channels = prefix[9]
    pre_skip = struct.unpack_from("<H", prefix, 10)[0]
    input_rate = struct.unpack_from("<I", prefix, 12)[0]
    return {
        "version": version,
        "channels": channels,
        "pre_skip": pre_skip,
        "input_sample_rate": input_rate or 48000,
    }


def is_opus_tags(prefix: bytes) -> bool:
    return prefix[:8] == b"OpusTags"


def validated_duration_seconds(granule: Optional[int], pre_skip: Optional[int]) -> float:
    """RFC 7845 section 4.3: playback time = (granule - pre-skip) / 48000."""
    if granule is None or granule < 0 or granule == GRANULE_UNKNOWN:
        return 0.0
    skip = pre_skip or 0
    return max(0, granule - skip) / 48000.0


def build_eos_page(serial: int, seq: int, granule: int) -> bytes:
    """Build a valid 27-byte empty End-Of-Stream page with a correct CRC.

    An empty page (zero segment table entries) is legal and cleanly closes
    a prefix that ends on a page boundary.
    """
    page = bytearray(HEADER_LEN)
    page[0:4] = OGG_MAGIC
    page[4] = OGG_VERSION
    page[5] = FLAG_EOS
    struct.pack_into("<q", page, 6, granule if granule >= 0 else 0)
    struct.pack_into("<I", page, 14, serial & 0xFFFFFFFF)
    struct.pack_into("<I", page, 18, seq & 0xFFFFFFFF)
    struct.pack_into("<I", page, 22, 0)  # CRC field zeroed while computing
    page[26] = 0                         # no segments
    struct.pack_into("<I", page, 22, ogg_crc(page))
    return bytes(page)


def format_clock(seconds: float) -> str:
    """Format seconds as H:MM:SS.t (tenths) for the UI."""
    if seconds is None or seconds < 0:
        seconds = 0.0
    tenths = int(round(seconds * 10))
    h, rem = divmod(tenths, 36000)
    m, rem = divmod(rem, 600)
    s, t = divmod(rem, 10)
    if h:
        return f"{h}:{m:02d}:{s:02d}.{t}"
    return f"{m:02d}:{s:02d}.{t}"
