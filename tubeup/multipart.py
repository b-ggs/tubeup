#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# multipart.py - Resumable, parallel IA-S3 multipart uploads for large files

# Copyright (C) 2018 Bibliotheca Anonoma
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
"""Resumable, parallel multipart uploads to the Internet Archive's S3-like API.

A large file is split into parts that are uploaded in parallel, each on its
own connection. A part that fails, or that crawls below a minimum speed, is
retried on a fresh connection. The UploadId is saved in a sidecar state file
(``<file>.ia-multipart.json``) so that an interrupted upload can be resumed:
the next run asks IA which parts it already has (ListParts) and only sends
the missing ones.

Standalone usage::

    python -m tubeup.multipart <identifier> <file> [--config <ia.ini>]
                               [--part-size 512M] [--parallel 4] ...
"""

import argparse
import base64
import collections
import hashlib
import json
import logging
import math
import os
import random
import re
import signal
import sys
import threading
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote

import requests
from internetarchive.auth import S3Auth
from internetarchive.iarequest import S3Request


log = logging.getLogger(__name__)

S3_ENDPOINT = 'https://s3.us.archive.org'
METADATA_ENDPOINT = 'https://archive.org/metadata'
TASKS_ENDPOINT = 'https://archive.org/services/tasks.php'

KiB = 1024
MiB = 1024 * KiB
GiB = 1024 * MiB
TiB = 1024 * GiB

DEFAULT_THRESHOLD = 1 * GiB
# IA queues one archive task per part PUT (and one for the complete), and
# rate-limits items with many queued tasks, so parts are large: a 28 GiB
# file is 56 parts.
DEFAULT_PART_SIZE = 512 * MiB
DEFAULT_PARALLEL = 4
DEFAULT_RETRIES = 30
DEFAULT_MIN_SPEED = 256 * KiB      # bytes per second
DEFAULT_MIN_SPEED_TIME = 60        # seconds
# After this many slow aborts in a row, a part is sent without the speed
# check: when IA itself is slow, every connection is, and resending won't help.
DEFAULT_SLOW_RETRIES = 3
# A part is also slow if it is below this fraction of the median speed of
# the last DEFAULT_SPEED_HISTORY parts of this upload that went through, once
# at least DEFAULT_SPEED_MIN_PARTS have. 0 disables this relative check. Off
# by default: it applies for the whole part, so it mostly ends up resending
# parts that were nearly done when IA throttled their connection, which
# throws away their progress.
DEFAULT_MIN_SPEED_RATIO = 0
# Each new connection to IA-S3 gets a speed that stays about the same for its
# whole life, anywhere from ~0.3 to ~8 MiB/s from the same machine at the same
# moment. So each request is measured early: if it is slower than
# DEFAULT_REROLL_SPEED between REROLL_GRACE and DEFAULT_REROLL_TIME seconds in,
# it is resent at once on a new connection. That costs a few MiB, where a
# 512 MiB part left on a 0.3 MiB/s connection takes half an hour. These
# reconnects don't count as retries. After DEFAULT_REROLLS of them, a part
# keeps the connection it gets. 0 speed disables this.
DEFAULT_REROLL_SPEED = 1536 * KiB  # bytes per second
DEFAULT_REROLL_TIME = 20           # seconds
DEFAULT_REROLLS = 10
REROLL_GRACE = 5                   # seconds; skips filling the socket buffer
# When IA is slow for everyone, every new connection is slow too, and the
# checks above only throw away progress. So once DEFAULT_SLOW_IA_AFTER
# slow-start checks in a row, across all parts of the upload, found nothing
# at DEFAULT_REROLL_SPEED, the upload stops reconnecting for
# DEFAULT_SLOW_IA_TIME seconds, and the minimum speed drops to
# SLOW_IA_FLOOR_RATIO times the median speed of those connections (if that
# is lower). Then it checks connections again, but the lower minimum stays
# until one of them is fast: parts sent while IA was slow are often still
# going at that speed, and resending them throws away their progress.
# 0 disables this.
DEFAULT_SLOW_IA_AFTER = 6
DEFAULT_SLOW_IA_TIME = 600         # seconds
SLOW_IA_FLOOR_RATIO = 0.5
DEFAULT_SPEED_HISTORY = 8
DEFAULT_SPEED_MIN_PARTS = 2
DEFAULT_CONNECT_TIMEOUT = 60       # seconds
DEFAULT_READ_TIMEOUT = 300         # seconds
DEFAULT_PROGRESS_INTERVAL = 30     # seconds
DEFAULT_SLOWDOWN_SLEEP = 30        # seconds, first wait after a 503 SlowDown
MAX_SLOWDOWN_SLEEP = 300           # seconds, cap of the exponential backoff
# Total time one request may spend waiting for IA to accept it (503 SlowDown
# answers and over-limit waits) before the upload fails.
DEFAULT_SLOWDOWN_BUDGET = 2 * 3600  # seconds
# IA reads a whole part before it answers 503 SlowDown, so a part is only
# sent when ?check_limit says IA isn't over its task limits. If it stays
# over them this long, the part is sent anyway (503 is the fallback).
DEFAULT_CHECK_LIMIT_MAX_WAIT = 600  # seconds
CHECK_LIMIT_CACHE = 10              # seconds

# Standard S3 limits: parts are 5 MiB to 5 GiB (the last part may be smaller),
# and an upload has at most 10000 parts.
MIN_PART_SIZE = 5 * MiB
MAX_PART_SIZE = 5 * GiB
MAX_PARTS = 10000

STATE_SUFFIX = '.ia-multipart.json'
STATE_VERSION = 1

_SIZE_UNITS = {'': 1, 'B': 1, 'K': KiB, 'M': MiB, 'G': GiB, 'T': TiB}


class MultipartError(Exception):
    """A multipart upload failed and can't be retried right now."""


class S3Error(MultipartError):
    """IA-S3 answered with an error status or an <Error> document."""

    def __init__(self, status, code, message, what=''):
        self.status = status
        self.code = code
        self.message = message
        self.what = what
        super(S3Error, self).__init__(
            '%s: HTTP %s %s: %s' % (what or 'IA-S3 request', status, code, message))


class LowSpeedError(Exception):
    """A part was sent slower than the minimum speed for too long."""

    def __init__(self, speed, seconds, threshold=0, why=None, reroll=False):
        self.speed = speed
        self.seconds = seconds
        self.threshold = threshold
        self.why = why
        self.reroll = reroll
        if reroll:
            msg = 'slow start: %s over %ds (want %s)' % (
                format_speed(speed), seconds, format_speed(threshold))
        else:
            detail = 'threshold %s' % format_speed(threshold)
            if why:
                detail += ' = %s' % why
            msg = 'slow: %s for %ds (%s)' % (format_speed(speed), seconds,
                                              detail)
        super(LowSpeedError, self).__init__(msg)


class UploadStopped(Exception):
    """Raised inside a worker when another part failed for good."""


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------

def parse_size(value):
    """
    Parse a human size like ``100M``, ``1.5G``, ``512KiB`` or ``1048576``.
    Units are binary (K = 1024).

    :param value:  A string or a number.
    :return:       The size in bytes as an int.
    """
    if isinstance(value, (int, float)):
        return int(value)
    m = re.match(r'^\s*([0-9]*\.?[0-9]+)\s*([KMGT]?)(?:I?B)?\s*$',
                 str(value), re.IGNORECASE)
    if not m:
        raise ValueError('Invalid size: %r' % (value,))
    return int(float(m.group(1)) * _SIZE_UNITS[m.group(2).upper()])


def format_size(n):
    if n >= GiB:
        return '%.1f GiB' % (n / GiB)
    if n >= MiB:
        return '%.1f MiB' % (n / MiB)
    if n >= KiB:
        return '%.1f KiB' % (n / KiB)
    return '%d B' % n


def format_speed(bytes_per_second):
    return '%.2f MiB/s' % (bytes_per_second / MiB)


def format_duration(seconds):
    if seconds is None:
        return '?'
    seconds = int(round(seconds))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    if h:
        return '%dh%02dm' % (h, m)
    if m:
        return '%dm%02ds' % (m, s)
    return '%ds' % s


def format_elapsed(seconds):
    """H:MM:SS, for the time since an upload started."""
    seconds = max(0, int(seconds))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return '%d:%02d:%02d' % (h, m, s)


def choose_part_size(file_size, part_size):
    """
    Return a part size that keeps the upload within S3's limits: at least
    MIN_PART_SIZE and few enough parts (MAX_PARTS). Grows the requested size
    if needed, rounded up to a whole MiB.
    """
    part_size = max(int(part_size), MIN_PART_SIZE)
    if math.ceil(file_size / part_size) > MAX_PARTS:
        part_size = int(math.ceil(file_size / MAX_PARTS / MiB) * MiB)
    if part_size > MAX_PART_SIZE:
        raise ValueError('File too large for a multipart upload: %d bytes'
                         % file_size)
    return part_size


def plan_parts(file_size, part_size):
    """
    Split a file into parts.

    :return:  A list of (part_number, offset, length), part numbers from 1.
    """
    if file_size <= 0:
        raise ValueError('Cannot multipart-upload an empty file')
    parts = []
    offset = 0
    number = 1
    while offset < file_size:
        length = min(part_size, file_size - offset)
        parts.append((number, offset, length))
        offset += length
        number += 1
    return parts


def normalize_etag(etag):
    return (etag or '').strip().strip('"').lower()


def md5_of_range(path, offset, length, chunk_size=4 * MiB, stop_event=None):
    """Return the MD5 digest (bytes) of length bytes of path at offset."""
    md5 = hashlib.md5()
    with open(path, 'rb') as f:
        f.seek(offset)
        remaining = length
        while remaining > 0:
            if stop_event is not None and stop_event.is_set():
                raise UploadStopped()
            chunk = f.read(min(chunk_size, remaining))
            if not chunk:
                raise MultipartError('%s shrank while reading it' % path)
            md5.update(chunk)
            remaining -= len(chunk)
    return md5.digest()


def md5_of_file(path, chunk_size=4 * MiB):
    md5 = hashlib.md5()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(chunk_size), b''):
            md5.update(chunk)
    return md5.hexdigest()


def state_path_for(path):
    return path + STATE_SUFFIX


def file_signature(path):
    st = os.stat(path)
    return st.st_size, st.st_mtime_ns


def load_state(path):
    """Load the sidecar state of path, or return None."""
    try:
        with open(state_path_for(path), 'r', encoding='utf-8') as f:
            state = json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        log.warning('Ignoring unreadable state file %s: %s',
                    state_path_for(path), e)
        return None
    if not isinstance(state, dict):
        return None
    return state


def save_state(path, state):
    """Write the sidecar state atomically."""
    target = state_path_for(path)
    tmp = target + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(state, f, indent=2, sort_keys=True)
        f.write('\n')
    os.replace(tmp, target)


def remove_state(path):
    try:
        os.remove(state_path_for(path))
    except FileNotFoundError:
        pass


def state_matches(state, identifier, key, size, mtime_ns):
    """
    True if a saved state belongs to this upload: same item, same file name
    on IA, and a local file of the same size and mtime. The part size is
    taken from the state, so it doesn't have to match the current setting.
    """
    if not state or state.get('version') != STATE_VERSION:
        return False
    try:
        return (state['identifier'] == identifier and
                state['key'] == key and
                int(state['size']) == size and
                int(state['mtime_ns']) == mtime_ns and
                bool(state['upload_id']) and
                int(state['part_size']) >= MIN_PART_SIZE)
    except (KeyError, TypeError, ValueError):
        return False


def _local(tag):
    return tag.rsplit('}', 1)[-1]


def _child_text(elem, name):
    for child in elem:
        if _local(child.tag) == name:
            return child.text or ''
    return None


def parse_error(text):
    """
    Return (code, message) if text is an S3 <Error> document, else None.
    """
    if not text or '<Error' not in text:
        return None
    try:
        root = ET.fromstring(text.encode('utf-8') if isinstance(text, str) else text)
    except ET.ParseError:
        return ('MalformedError', text[:200])
    if _local(root.tag) != 'Error':
        return None
    return (_child_text(root, 'Code') or 'Error',
            _child_text(root, 'Message') or '')


def parse_initiate(text):
    root = ET.fromstring(text.encode('utf-8'))
    upload_id = _child_text(root, 'UploadId')
    if not upload_id:
        raise MultipartError('No UploadId in initiate response: %s' % text[:300])
    return upload_id


def parse_list_parts(text):
    """
    Parse a ListPartsResult.

    :return:  (parts, is_truncated, next_marker), with parts a dict of
              part_number -> (etag, size).
    """
    root = ET.fromstring(text.encode('utf-8'))
    parts = {}
    for child in root:
        if _local(child.tag) != 'Part':
            continue
        number = int(_child_text(child, 'PartNumber'))
        parts[number] = (normalize_etag(_child_text(child, 'ETag')),
                         int(_child_text(child, 'Size')))
    truncated = (_child_text(root, 'IsTruncated') or '').lower() == 'true'
    next_marker = _child_text(root, 'NextPartNumberMarker')
    return parts, truncated, next_marker


def build_complete_xml(parts):
    """
    Build a CompleteMultipartUpload body.

    :param parts:  An iterable of (part_number, etag), etag with or
                   without quotes.
    """
    body = ['<CompleteMultipartUpload>']
    for number, etag in sorted(parts):
        body.append('<Part><PartNumber>%d</PartNumber><ETag>"%s"</ETag></Part>'
                    % (number, normalize_etag(etag)))
    body.append('</CompleteMultipartUpload>')
    return ''.join(body)


# --------------------------------------------------------------------------
# Progress reporting
# --------------------------------------------------------------------------

class Progress(object):
    """
    Thread-safe progress tracker that prints self-contained,
    newline-terminated status lines (no ``\\r``) at a fixed interval.
    Every line it prints starts with the time since the upload started,
    like ``[multipart 1:02:03]``.

    Progress counts bytes as they are handed to the socket, including parts
    in flight, so lines move smoothly. Bytes that IA already had when the
    upload was resumed count as done but not toward the speeds.
    """

    def __init__(self, name, total, parts_total, interval=DEFAULT_PROGRESS_INTERVAL,
                 out=None, enabled=True, window=60, clock=time.monotonic,
                 part_speeds=None):
        self.name = name
        self.total = total
        self.parts_total = parts_total
        self.interval = interval
        self.out = out
        self.enabled = enabled
        self.window = window
        self.clock = clock
        self.part_speeds = part_speeds
        self.lock = threading.Lock()
        self.start_time = clock()
        self.resumed_bytes = 0
        self.resumed_parts = 0
        self.completed_bytes = 0     # parts finished in this run
        self.parts_done = 0
        self.inflight = {}           # part number -> bytes sent so far
        self.sent_total = 0          # every byte handed to a socket
        self.samples = collections.deque([(self.start_time, 0)])
        self.retries = 0
        self.slow_aborts = 0
        self.reconnects = 0
        self.slow_periods = 0
        self.slowdowns = 0
        self.limit_waits = 0
        self._stop = threading.Event()
        self._thread = None

    def emit(self, msg):
        if not self.enabled:
            return
        out = self.out or sys.stdout
        elapsed = format_elapsed(self.clock() - self.start_time)
        print('[multipart %s] %s' % (elapsed, msg), file=out, flush=True)

    def event(self, msg):
        log.info('%s: %s', self.name, msg)
        self.emit('%s: %s' % (self.name, msg))

    # Counters, called from the worker threads.

    def part_resumed(self, length):
        with self.lock:
            self.resumed_bytes += length
            self.resumed_parts += 1
            self.parts_done += 1

    def part_started(self, number):
        with self.lock:
            self.inflight[number] = 0

    def add_sent(self, number, n):
        with self.lock:
            self.inflight[number] = self.inflight.get(number, 0) + n
            self.sent_total += n

    def part_failed(self, number, slow=False):
        with self.lock:
            self.inflight.pop(number, None)
            self.retries += 1
            if slow:
                self.slow_aborts += 1

    def part_reconnected(self, number):
        with self.lock:
            self.inflight.pop(number, None)
            self.reconnects += 1

    def ia_slow(self):
        with self.lock:
            self.slow_periods += 1

    def slowed_down(self):
        with self.lock:
            self.slowdowns += 1

    def waited_for_limit(self):
        with self.lock:
            self.limit_waits += 1

    def part_finished(self, number, length):
        with self.lock:
            self.inflight.pop(number, None)
            self.completed_bytes += length
            self.parts_done += 1

    def part_abandoned(self, number):
        with self.lock:
            self.inflight.pop(number, None)

    # Reporting.

    def _speeds(self, now):
        """Return (current, average) speed in bytes/s for this run."""
        self.samples.append((now, self.sent_total))
        while len(self.samples) > 2 and self.samples[1][0] <= now - self.window:
            self.samples.popleft()
        t0, b0 = self.samples[0]
        current = (self.sent_total - b0) / (now - t0) if now > t0 else 0.0
        elapsed = now - self.start_time
        new_done = self.completed_bytes + sum(self.inflight.values())
        average = new_done / elapsed if elapsed > 0 else 0.0
        return current, average

    def status_line(self):
        with self.lock:
            now = self.clock()
            current, average = self._speeds(now)
            done = (self.resumed_bytes + self.completed_bytes +
                    sum(self.inflight.values()))
            done = min(done, self.total)
            remaining = self.total - done
            eta = remaining / average if average > 0 else None
            pct = 100.0 * done / self.total if self.total else 100.0
            unit, div = ('GiB', GiB) if self.total >= GiB else ('MiB', MiB)
            line = ('%s  %.2f/%.2f %s (%.1f%%)  %s now, %s avg  ETA %s  '
                    'parts %d/%d (%d active)  retries %d'
                    % (self.name, done / div, self.total / div, unit, pct,
                       format_speed(current), format_speed(average),
                       format_duration(eta), self.parts_done,
                       self.parts_total, len(self.inflight), self.retries))
            if self.slow_aborts:
                line += ' (%d slow)' % self.slow_aborts
            if self.reconnects:
                line += '  slow-start reconnects %d' % self.reconnects
            if self.slow_periods:
                line += '  IA slow x%d' % self.slow_periods
            if self.slowdowns or self.limit_waits:
                busy = []
                if self.slowdowns:
                    busy.append('503 SlowDown x%d' % self.slowdowns)
                if self.limit_waits:
                    busy.append('over-limit waits x%d' % self.limit_waits)
                line += '  IA busy (%s)' % ', '.join(busy)
            median = (self.part_speeds.median()
                      if self.part_speeds is not None else None)
            if median is not None:
                line += '  part median %s' % format_speed(median)
            if self.resumed_bytes:
                line += '  resumed %s' % format_size(self.resumed_bytes)
            return line

    def print_status(self):
        self.emit(self.status_line())

    def summary(self):
        with self.lock:
            elapsed = self.clock() - self.start_time
            new = self.completed_bytes
            average = new / elapsed if elapsed > 0 else 0.0
            line = ('uploaded %s in %s (%s avg), %d parts sent, %d resumed '
                    '(%s), retries %d (%d slow), slow-start reconnects %d'
                    % (format_size(new), format_duration(elapsed),
                       format_speed(average), self.parts_done - self.resumed_parts,
                       self.resumed_parts, format_size(self.resumed_bytes),
                       self.retries, self.slow_aborts, self.reconnects))
            if self.slow_periods:
                line += ', IA slow periods %d' % self.slow_periods
            return line

    def start(self):
        if not self.enabled or not self.interval or self.interval <= 0:
            return
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name='multipart-progress')
        self._thread.start()

    def _run(self):
        while not self._stop.wait(self.interval):
            self.print_status()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None


class PartSpeeds(object):
    """
    Thread-safe record of how fast this upload's parts went through, used
    to decide when a part in flight is slow.

    The threshold is max(floor, ratio * median of the last `history`
    completed parts). Until `min_parts` parts have completed, or with
    ratio 0, only the floor applies.
    """

    def __init__(self, floor=DEFAULT_MIN_SPEED, ratio=DEFAULT_MIN_SPEED_RATIO,
                 history=DEFAULT_SPEED_HISTORY,
                 min_parts=DEFAULT_SPEED_MIN_PARTS):
        self.floor = floor or 0
        self.ratio = ratio or 0
        self.min_parts = min_parts
        self.lock = threading.Lock()
        self.speeds = collections.deque(maxlen=history)

    def add(self, speed):
        with self.lock:
            self.speeds.append(speed)

    def median(self):
        """Median of the recent part speeds, or None if too few."""
        with self.lock:
            speeds = sorted(self.speeds)
        if len(speeds) < max(1, self.min_parts):
            return None
        mid = len(speeds) // 2
        if len(speeds) % 2:
            return speeds[mid]
        return (speeds[mid - 1] + speeds[mid]) / 2.0

    def threshold(self):
        """Return (bytes_per_second, explanation or None)."""
        median = self.median() if self.ratio > 0 else None
        if median is not None and self.ratio * median > self.floor:
            return (self.ratio * median,
                    '%.2f x median %s' % (self.ratio, format_speed(median)))
        return self.floor, None


class SlowIA(object):
    """
    Thread-safe record of one upload's slow-start checks, to notice when IA
    is slow for every connection and checking more of them won't help.

    After `after` failed checks in a row, a slow period starts that lasts
    `duration` seconds, during which checks aren't recorded. From then on,
    until a check passes, floor() offers a lower minimum speed.
    """

    def __init__(self, after=DEFAULT_SLOW_IA_AFTER,
                 duration=DEFAULT_SLOW_IA_TIME, clock=time.monotonic):
        self.after = max(0, int(after or 0))
        self.duration = duration or 0
        self.clock = clock
        self.lock = threading.Lock()
        self.misses = []
        self.until = None
        self.speed = None      # median speed of the misses that started it
        self.periods = 0

    def _active(self):
        return self.until is not None and self.clock() < self.until

    def active(self):
        with self.lock:
            return self._active()

    def record(self, speed, ok):
        """
        Record one slow-start check. Returns the median speed of the
        failed checks if this one started a slow period, else None.
        """
        if not self.after or not self.duration:
            return None
        with self.lock:
            if self._active():
                return None
            if ok:
                self.misses = []
                self.speed = None
                return None
            self.misses.append(speed)
            if len(self.misses) < self.after:
                return None
            speeds = sorted(self.misses)
            self.misses = []
            self.speed = speeds[len(speeds) // 2]
            self.until = self.clock() + self.duration
            self.periods += 1
            return self.speed

    def floor(self, threshold):
        """
        Since a slow period started and until a check passes,
        (bytes_per_second, explanation) to use instead of `threshold` if
        that is lower; otherwise None.
        """
        with self.lock:
            speed = self.speed
        if speed is None:
            return None
        lowered = SLOW_IA_FLOOR_RATIO * speed
        if lowered >= threshold:
            return None
        return lowered, 'IA slow: %.1f x %s' % (SLOW_IA_FLOOR_RATIO,
                                                 format_speed(speed))


# --------------------------------------------------------------------------
# Part body with a minimum-speed watchdog
# --------------------------------------------------------------------------

class PartReader(object):
    """
    A file-like view of one part of a file, used as a request body.

    It has a length (so requests sends Content-Length; IA-S3 doesn't support
    chunked uploads), supports tell/seek (so requests can rewind it on a
    redirect), reports the bytes read through on_read, and raises
    LowSpeedError when fewer than min_speed bytes/s were read over the last
    min_speed_time seconds. min_speed is a number, or a callable that
    returns (bytes_per_second, explanation), like PartSpeeds.threshold.

    With reroll_speed, it also raises LowSpeedError (with reroll=True) once,
    reroll_time seconds after the body started, if fewer than reroll_speed
    bytes/s were read since the grace period ended. on_start, if given, is
    called with (speed, ok) when that check is made.
    """

    def __init__(self, path, offset, length, on_read=None, min_speed=0,
                 min_speed_time=DEFAULT_MIN_SPEED_TIME, stop_event=None,
                 clock=time.monotonic, reroll_speed=0,
                 reroll_time=DEFAULT_REROLL_TIME, on_start=None):
        self.path = path
        self.on_start = on_start
        self.offset = offset
        self.length = length
        self.on_read = on_read
        self.min_speed = min_speed or 0
        self.min_speed_time = min_speed_time
        self.reroll_speed = reroll_speed or 0
        self.reroll_time = reroll_time or 0
        self.reroll_grace = min(REROLL_GRACE, self.reroll_time / 4.0)
        self.stop_event = stop_event
        self.clock = clock
        self._f = open(path, 'rb')
        self._pos = 0
        self._f.seek(offset)
        self._reset_watch()

    def _reset_watch(self):
        now = self.clock()
        self._start = now
        self._samples = collections.deque([(now, self._pos)])
        self._reroll_mark = None
        self._reroll_last = (now, self._pos)
        self._reroll_done = not (self.reroll_speed and self.reroll_time)

    def __len__(self):
        return self.length

    def __iter__(self):
        while True:
            chunk = self.read(64 * KiB)
            if not chunk:
                break
            yield chunk

    def tell(self):
        return self._pos

    def seek(self, pos, whence=os.SEEK_SET):
        if whence == os.SEEK_CUR:
            pos += self._pos
        elif whence == os.SEEK_END:
            pos += self.length
        pos = max(0, min(pos, self.length))
        self._f.seek(self.offset + pos)
        self._pos = pos
        self._reset_watch()
        return pos

    def read(self, size=-1):
        if self.stop_event is not None and self.stop_event.is_set():
            raise UploadStopped()
        remaining = self.length - self._pos
        if size is None or size < 0 or size > remaining:
            size = remaining
        if size <= 0:
            return b''
        data = self._f.read(size)
        self._pos += len(data)
        if self.on_read is not None and data:
            self.on_read(len(data))
        self._check_speed()
        return data

    def _threshold(self):
        if callable(self.min_speed):
            return self.min_speed()
        return self.min_speed, None

    def _check_start(self, now):
        elapsed = now - self._start
        if self._reroll_mark is None:
            if elapsed < self.reroll_grace:
                self._reroll_last = (now, self._pos)
                return
            # Measure from the last read before the grace period ended, so
            # a connection that stalled through it isn't measured over a
            # window of almost nothing.
            self._reroll_mark = self._reroll_last
        if elapsed < self.reroll_time:
            return
        self._reroll_done = True
        t0, p0 = self._reroll_mark
        if now <= t0:
            return
        speed = (self._pos - p0) / (now - t0)
        ok = speed >= self.reroll_speed
        if self.on_start is not None:
            self.on_start(speed, ok)
        if not ok:
            raise LowSpeedError(speed, now - t0, self.reroll_speed,
                                reroll=True)

    def _check_speed(self):
        now = self.clock()
        if not self._reroll_done:
            self._check_start(now)
        if not self.min_speed or not self.min_speed_time:
            return
        samples = self._samples
        if now - samples[-1][0] >= 1:
            samples.append((now, self._pos))
        boundary = now - self.min_speed_time
        while len(samples) > 1 and samples[1][0] <= boundary:
            samples.popleft()
        t0, p0 = samples[0]
        if t0 > boundary or now <= t0:
            return  # less than a full window of history yet
        speed = (self._pos - p0) / (now - t0)
        threshold, why = self._threshold()
        if speed < threshold:
            raise LowSpeedError(speed, now - t0, threshold, why)

    def close(self):
        self._f.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


# --------------------------------------------------------------------------
# The uploader
# --------------------------------------------------------------------------

class MultipartUploader(object):
    """
    Upload one file to an IA item with a resumable multipart upload.

    :param identifier:        The IA item identifier.
    :param path:              The local file.
    :param access_key:        IA-S3 access key.
    :param secret_key:        IA-S3 secret key.
    :param key:               File name in the item (default: basename).
    :param metadata:          Item metadata, sent on initiate together with
                              x-archive-auto-make-bucket. IA only uses it if
                              the item doesn't exist yet.
    :param part_size:         Part size in bytes.
    :param parallel:          Number of parts uploaded at the same time.
    :param retries:           Attempts per request after the first one.
                              503 SlowDown answers don't count.
    :param min_speed:         Minimum bytes/s for a part (the floor of the
                              slow-part threshold), 0 to disable.
    :param min_speed_time:    Window in seconds for the speed check.
    :param min_speed_ratio:   A part is also slow below this fraction of
                              the median speed of recent completed parts.
                              0 disables this relative check.
    :param slow_retries:      Slow aborts in a row after which a part is
                              sent without the speed check.
    :param reroll_speed:      Minimum bytes/s early in each part request;
                              a slower one is resent at once on a new
                              connection. 0 disables.
    :param reroll_time:       Seconds into a request when it is measured.
    :param rerolls:           Slow-start reconnects per part, after which
                              the part keeps the connection it gets.
    :param slow_ia_after:     Failed slow-start checks in a row (any part)
                              after which IA counts as slow for everyone:
                              no reconnects, and a lower minimum speed.
                              0 disables.
    :param slow_ia_time:      Seconds such a slow period lasts.
    :param timeout:           (connect, read) timeout in seconds per request.
    :param progress_interval: Seconds between status lines, 0 to disable.
    :param queue_derive:      Queue IA's derive task after the upload.
    :param keep_old_version:  Keep an existing file of the same name in the
                              item's history (sent on complete, as the IA
                              docs require for multipart).
    :param delete:            Delete the local file after a verified upload.
    :param slowdown_budget:   Seconds one request may wait for IA (503
                              SlowDown and over-limit waits) before failing.
    :param check_limit:       Before sending a part, ask IA-S3 (?check_limit)
                              whether it is over its task limits, and wait
                              instead of sending a body IA would refuse.
    :param check_limit_max_wait: Send anyway after waiting this long.
    :param verbose:           Print progress and events.
    """

    def __init__(self, identifier, path, access_key, secret_key, key=None,
                 metadata=None, part_size=DEFAULT_PART_SIZE,
                 parallel=DEFAULT_PARALLEL, retries=DEFAULT_RETRIES,
                 min_speed=DEFAULT_MIN_SPEED,
                 min_speed_time=DEFAULT_MIN_SPEED_TIME,
                 min_speed_ratio=DEFAULT_MIN_SPEED_RATIO,
                 slow_retries=DEFAULT_SLOW_RETRIES,
                 reroll_speed=DEFAULT_REROLL_SPEED,
                 reroll_time=DEFAULT_REROLL_TIME, rerolls=DEFAULT_REROLLS,
                 slow_ia_after=DEFAULT_SLOW_IA_AFTER,
                 slow_ia_time=DEFAULT_SLOW_IA_TIME,
                 timeout=(DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT),
                 progress_interval=DEFAULT_PROGRESS_INTERVAL,
                 queue_derive=True, keep_old_version=False, delete=False,
                 verbose=True, out=None, endpoint=S3_ENDPOINT,
                 metadata_endpoint=METADATA_ENDPOINT,
                 tasks_endpoint=TASKS_ENDPOINT,
                 slowdown_sleep=DEFAULT_SLOWDOWN_SLEEP,
                 slowdown_budget=DEFAULT_SLOWDOWN_BUDGET,
                 check_limit=True,
                 check_limit_max_wait=DEFAULT_CHECK_LIMIT_MAX_WAIT,
                 session_factory=requests.Session, sleep=time.sleep,
                 clock=time.monotonic):
        self.identifier = identifier
        self.path = path
        self.key = key or os.path.basename(path)
        self.metadata = metadata or {}
        self.part_size = int(part_size)
        self.parallel = max(1, int(parallel))
        self.retries = max(0, int(retries))
        self.min_speed = min_speed
        self.min_speed_time = min_speed_time
        self.slow_retries = slow_retries
        self.reroll_speed = reroll_speed or 0
        self.reroll_time = reroll_time
        self.rerolls = max(0, int(rerolls))
        self.part_speeds = PartSpeeds(min_speed, min_speed_ratio)
        self.clock = clock
        self.slow_ia = SlowIA(slow_ia_after if self.reroll_speed else 0,
                              slow_ia_time, clock=clock)
        self.timeout = timeout
        self.progress_interval = progress_interval
        self.queue_derive = queue_derive
        self.keep_old_version = keep_old_version
        self.delete = delete
        self.verbose = verbose
        self.out = out
        self.endpoint = endpoint.rstrip('/')
        self.metadata_endpoint = metadata_endpoint.rstrip('/')
        self.tasks_endpoint = tasks_endpoint
        self.slowdown_sleep = slowdown_sleep
        self.slowdown_budget = slowdown_budget
        self.check_limit = check_limit
        self.check_limit_max_wait = check_limit_max_wait
        self._limit_lock = threading.Lock()
        self._limit_cache = (None, None)   # (time, over_limit)
        self.session_factory = session_factory
        self.sleep = sleep
        self._access_key = access_key
        self._secret_key = secret_key
        self._auth = S3Auth(access_key, secret_key)
        self._local = threading.local()
        self._stop = threading.Event()
        self.url = '%s/%s/%s' % (self.endpoint, identifier,
                                 quote(self.key.encode('utf-8')))
        self.progress = None
        self.upload_id = None

    # --- output -----------------------------------------------------------

    def _event(self, msg):
        if self.progress is not None:
            self.progress.event(msg)
        else:
            log.info('%s: %s', self.key, msg)
            if self.verbose:
                print('[multipart] %s: %s' % (self.key, msg),
                      file=self.out or sys.stdout, flush=True)

    # --- HTTP -------------------------------------------------------------

    def _session(self):
        session = getattr(self._local, 'session', None)
        if session is None:
            session = self.session_factory()
            self._local.session = session
        return session

    def _reset_session(self):
        """Drop this thread's session, so the next request uses a new
        connection."""
        session = getattr(self._local, 'session', None)
        if session is not None:
            try:
                session.close()
            except Exception:
                pass
        self._local.session = None

    def _backoff(self, attempt):
        return min(2 ** attempt, 60) * (0.5 + random.random() / 2)

    def _request(self, what, method, params=None, headers=None, data=None,
                 make_body=None, prepared=None, on_fail=None,
                 retry_codes=(), gate=False):
        """
        Send one IA-S3 request with retries.

        Connection errors, timeouts, slow parts and 5xx answers are retried
        with backoff, up to self.retries times. 503 SlowDown is retried
        without counting against the limit. Other errors raise S3Error.

        :param make_body:  Called for each attempt to get a fresh body.
        :param prepared:   Called for each attempt to get a PreparedRequest
                           (used for the initiate request).
        :param on_fail:    Called with (exception_or_None, slow) when an
                           attempt fails and will be retried, and with
                           (reason, True, True) for a slow-start reconnect,
                           which doesn't count as a retry.
        :param retry_codes: Extra S3 error codes to treat as retriable.
        :param gate:       Wait for IA's check_limit before each attempt.
        """
        attempt = 0
        busy = {'waited': 0.0, 'slowdowns': 0}
        while True:
            if self._stop.is_set():
                raise UploadStopped()
            if gate and self.check_limit:
                self._wait_for_capacity(what, busy)
            body = make_body() if make_body is not None else data
            reason = None
            slow = False
            reroll = False
            try:
                session = self._session()
                if prepared is not None:
                    response = session.send(prepared(), timeout=self.timeout)
                else:
                    response = session.request(
                        method, self.url, params=params, headers=headers,
                        data=body, auth=self._auth, timeout=self.timeout)
                text = response.text
            except UploadStopped:
                raise
            except LowSpeedError as e:
                self._reset_session()
                reason = str(e)
                slow = True
                reroll = e.reroll
            except (requests.RequestException, OSError) as e:
                self._reset_session()
                reason = '%s: %s' % (type(e).__name__, e)
            finally:
                if hasattr(body, 'close'):
                    body.close()

            if reason is None:
                error = parse_error(text)
                if response.status_code < 300 and error is None:
                    return response
                code, message = error or ('HTTP%d' % response.status_code,
                                          text[:200])
                if response.status_code == 503 and code == 'SlowDown':
                    sent = ''
                    if isinstance(body, PartReader):
                        sent = ' after sending %s of %s' % (
                            format_size(body.tell()), format_size(body.length))
                    if on_fail is not None:
                        on_fail(None, False)
                    if self.progress is not None:
                        self.progress.slowed_down()
                    delay = self._busy_wait(busy, 'IA busy (503 SlowDown: %s)%s'
                                            % (message, sent), what)
                    self.sleep(delay)
                    continue
                if (response.status_code >= 500 or
                        response.status_code == 429 or code in retry_codes):
                    reason = 'HTTP %d %s: %s' % (
                        response.status_code, code, message)
                else:
                    raise S3Error(response.status_code, code, message, what)

            if reroll:
                # A slow connection, caught early: reconnect at once. The
                # body only offers this a bounded number of times.
                if on_fail is not None:
                    on_fail(reason, True, True)
                else:
                    self._event('%s %s, reconnecting' % (what, reason))
                continue
            if attempt >= self.retries:
                if on_fail is not None:
                    on_fail(reason, slow)
                raise MultipartError('%s failed after %d attempts: %s'
                                     % (what, attempt + 1, reason))
            attempt += 1
            if slow:
                # Resend at once, on a new connection.
                self._event('%s %s, resending (retry %d/%d)'
                            % (what, reason, attempt, self.retries))
                if on_fail is not None:
                    on_fail(reason, slow)
                continue
            delay = self._backoff(attempt - 1)
            self._event('%s failed (%s), retry %d/%d in %ds'
                        % (what, reason, attempt, self.retries, delay))
            if on_fail is not None:
                on_fail(reason, slow)
            self.sleep(delay)

    def _busy_wait(self, busy, why, what):
        """
        Account for one wait for a busy IA, log it, and return how long to
        sleep. Raises MultipartError when the request's budget is spent.
        """
        delay = min(self.slowdown_sleep * 2 ** busy['slowdowns'],
                    MAX_SLOWDOWN_SLEEP) * (1 + random.random() / 2)
        if busy['waited'] + delay > self.slowdown_budget:
            raise MultipartError(
                '%s: IA-S3 stayed busy for %s (%s); giving up. Rerun to '
                'resume.' % (what, format_duration(busy['waited']), why))
        busy['slowdowns'] += 1
        busy['waited'] += delay
        self._event('%s: %s; waiting %s (%s of %s budget used)'
                    % (what, why, format_duration(delay),
                       format_duration(busy['waited']),
                       format_duration(self.slowdown_budget)))
        return delay

    def _over_limit(self):
        """
        Ask IA-S3 whether this key/item is over its task limits. Returns
        True, False, or None if the check failed. Cached for a few seconds
        across the worker threads.
        """
        with self._limit_lock:
            checked, over = self._limit_cache
            now = self.clock()
            if checked is not None and now - checked < CHECK_LIMIT_CACHE:
                return over
            try:
                response = self._session().get(
                    self.endpoint + '/',
                    params={'check_limit': 1, 'accesskey': self._access_key,
                            'bucket': self.identifier},
                    timeout=self.timeout)
                over = bool(int(response.json().get('over_limit', 0)))
            except (requests.RequestException, ValueError, TypeError,
                    AttributeError) as e:
                # Don't log the exception text: the URL has the access key.
                log.info('check_limit failed: %s', type(e).__name__)
                over = None
            self._limit_cache = (now, over)
            return over

    def _wait_for_capacity(self, what, busy):
        """Wait while IA says it is over its limits, up to a point."""
        started = busy['waited']
        while self._over_limit():
            if self._stop.is_set():
                raise UploadStopped()
            if busy['waited'] - started >= self.check_limit_max_wait:
                self._event('%s: IA still over its task limit after %s, '
                            'sending anyway' % (what, format_duration(
                                busy['waited'] - started)))
                return
            if self.progress is not None:
                self.progress.waited_for_limit()
            self.sleep(self._busy_wait(
                busy, 'IA over its task limit (check_limit), not sending yet',
                what))

    def initiate(self, size):
        headers = {'x-archive-size-hint': str(size)}

        def prepared():
            request = S3Request(method='POST', url=self.url + '?uploads',
                                headers=headers, metadata=self.metadata,
                                queue_derive=self.queue_derive,
                                access_key=self._access_key,
                                secret_key=self._secret_key)
            return request.prepare()

        response = self._request('initiate', 'POST', prepared=prepared,
                                 gate=True)
        return parse_initiate(response.text)

    def list_parts(self, upload_id):
        """Return a dict of part_number -> (etag, size) IA has."""
        parts = {}
        marker = None
        while True:
            params = {'uploadId': upload_id}
            if marker:
                params['part-number-marker'] = marker
            response = self._request('list parts', 'GET', params=params)
            page, truncated, marker = parse_list_parts(response.text)
            parts.update(page)
            if not truncated or not marker:
                return parts

    def abort(self, upload_id):
        self._request('abort', 'DELETE', params={'uploadId': upload_id})

    def complete(self, upload_id, parts):
        headers = {'Content-Type': 'application/xml'}
        if self.keep_old_version:
            headers['x-archive-keep-old-version'] = '1'
        if not self.queue_derive:
            headers['x-archive-queue-derive'] = '0'
        body = build_complete_xml(parts).encode('utf-8')
        response = self._request('complete', 'POST',
                                 params={'uploadId': upload_id},
                                 headers=headers, data=body)
        root = ET.fromstring(response.content)
        if _local(root.tag) != 'CompleteMultipartUploadResult':
            raise MultipartError('Unexpected complete response: %s'
                                 % response.text[:300])
        return normalize_etag(_child_text(root, 'ETag'))

    # --- parts ------------------------------------------------------------

    def _min_speed(self):
        """The slow-part threshold: (bytes_per_second, explanation)."""
        threshold, why = self.part_speeds.threshold()
        return self.slow_ia.floor(threshold) or (threshold, why)

    def _start_checked(self, speed, ok):
        median = self.slow_ia.record(speed, ok)
        if median is None:
            return
        if self.progress is not None:
            self.progress.ia_slow()
        lowered = self.slow_ia.floor(self.part_speeds.threshold()[0])
        self._event('IA looks slow: the last %d connections were all under '
                    '%s (median %s); not reconnecting for %s%s'
                    % (self.slow_ia.after, format_speed(self.reroll_speed),
                       format_speed(median),
                       format_duration(self.slow_ia.duration),
                       ', minimum speed %s' % format_speed(lowered[0])
                       if lowered else ''))

    def _upload_part(self, upload_id, number, offset, length, remote):
        """Upload one part unless IA already has it. Returns its ETag."""
        md5 = md5_of_range(self.path, offset, length, stop_event=self._stop)
        md5_hex = md5.hex()
        have = remote.get(number)
        if have is not None:
            if have == (md5_hex, length):
                self.progress.part_resumed(length)
                return number, md5_hex
            self._event('part %d on IA differs (size %d, etag %s), sending '
                        'it again' % (number, have[1], have[0]))

        headers = {'Content-MD5': base64.b64encode(md5).decode('ascii')}
        params = {'partNumber': number, 'uploadId': upload_id}
        progress = self.progress
        slow_in_a_row = [0]
        reconnects = [0]
        started = [None]

        def make_body():
            progress.part_started(number)
            started[0] = self.clock()
            check = (slow_in_a_row[0] < self.slow_retries and
                     (self.min_speed or self.part_speeds.ratio))
            reroll = (reconnects[0] < self.rerolls and
                      not self.slow_ia.active())
            return PartReader(self.path, offset, length,
                              on_read=lambda n: progress.add_sent(number, n),
                              min_speed=self._min_speed if check else 0,
                              min_speed_time=self.min_speed_time,
                              stop_event=self._stop,
                              reroll_speed=(self.reroll_speed if reroll
                                            else 0),
                              reroll_time=self.reroll_time,
                              on_start=self._start_checked)

        def on_fail(reason, slow, reroll=False):
            if reason is None:
                progress.part_abandoned(number)
                return
            if reroll:
                reconnects[0] += 1
                progress.part_reconnected(number)
                msg = 'part %d %s, reconnecting (%d/%d)' % (
                    number, reason, reconnects[0], self.rerolls)
                if reconnects[0] == self.rerolls:
                    msg += '; keeping the next connection'
                self._event(msg)
                return
            progress.part_failed(number, slow)
            slow_in_a_row[0] = slow_in_a_row[0] + 1 if slow else 0
            if slow and slow_in_a_row[0] == self.slow_retries:
                self._event('part %d was slow %d times in a row, sending it '
                            'without the speed check' % (number,
                                                         slow_in_a_row[0]))

        try:
            response = self._request('part %d' % number, 'PUT', params=params,
                                     headers=headers, make_body=make_body,
                                     on_fail=on_fail,
                                     retry_codes=('BadDigest',), gate=True)
        except BaseException:
            progress.part_abandoned(number)
            raise
        etag = normalize_etag(response.headers.get('ETag'))
        if etag and etag != md5_hex:
            progress.part_failed(number)
            raise MultipartError('part %d: IA returned ETag %s, expected %s'
                                 % (number, etag, md5_hex))
        elapsed = self.clock() - started[0]
        if elapsed > 0:
            self.part_speeds.add(length / elapsed)
        progress.part_finished(number, length)
        return number, md5_hex

    def _run_parts(self, upload_id, plan, remote):
        """
        Upload the parts with self.parallel daemon worker threads. Daemon
        threads (not a ThreadPoolExecutor) so that Ctrl-C or a failed part
        doesn't wait for parts that are stuck on a slow socket.
        """
        results = {}
        errors = []
        todo = collections.deque(plan)
        lock = threading.Lock()
        finished = threading.Event()

        def worker():
            while not self._stop.is_set():
                with lock:
                    if not todo:
                        return
                    number, offset, length = todo.popleft()
                try:
                    number, etag = self._upload_part(upload_id, number, offset,
                                                     length, remote)
                except BaseException as e:
                    with lock:
                        errors.append(e)
                    self._stop.set()
                    finished.set()
                    return
                with lock:
                    results[number] = etag
                    if len(results) == len(plan):
                        finished.set()

        for i in range(min(self.parallel, len(plan))):
            threading.Thread(target=worker, daemon=True,
                             name='multipart-%d' % (i + 1)).start()
        try:
            while not finished.wait(1):
                pass
        except BaseException:
            self._stop.set()
            raise
        if errors:
            raise errors[0]
        return results

    # --- remote file check ------------------------------------------------

    def _remote_file(self):
        """Return the item's files.json entry for key, or None."""
        url = '%s/%s/files' % (self.metadata_endpoint, self.identifier)
        try:
            response = self._session().get(url, timeout=self.timeout)
            response.raise_for_status()
            files = response.json().get('result') or []
        except (requests.RequestException, ValueError, AttributeError) as e:
            log.info('Could not list files of %s: %s', self.identifier, e)
            return None
        for f in files:
            if f.get('name') == self.key:
                return f
        return None

    def _find_complete_task(self, upload_id):
        """
        Return IA's catalog task for the completion of upload_id, or None.

        A complete request queues an archive.php task whose args carry
        complete_multipart_upload_id. Finding it confirms the completion even
        if the complete response was lost, or the state file was left over.
        """
        params = {'identifier': self.identifier, 'catalog': 1, 'history': 1,
                  'summary': 0}
        try:
            response = self._session().get(self.tasks_endpoint, params=params,
                                           auth=self._auth,
                                           timeout=self.timeout)
            response.raise_for_status()
            value = response.json().get('value') or {}
        except (requests.RequestException, ValueError, AttributeError) as e:
            log.info('Could not list tasks of %s: %s', self.identifier, e)
            return None
        for task in (value.get('catalog') or []) + (value.get('history') or []):
            args = task.get('args') or {}
            if (args.get('complete_multipart_upload_id') == upload_id and
                    args.get('complete_multipart_upload_filename',
                             self.key) == self.key):
                return task
        return None

    def _check_complete_task(self, upload_id):
        """
        If IA already completed upload_id, return its task, else None.
        Raises if that task failed.
        """
        task = self._find_complete_task(upload_id)
        if task is None:
            return None
        if task.get('color') == 'red' or task.get('status') == 'error':
            raise MultipartError('IA task %s that completes upload %s failed'
                                 % (task.get('task_id'), upload_id))
        return task

    def _finish_local(self):
        remove_state(self.path)
        if self.delete:
            os.remove(self.path)
            self._event('deleted local copy')

    # --- main entry point -------------------------------------------------

    def upload(self):
        """
        Upload the file, resuming a saved upload if there is one.

        :return:  A dict with identifier, key, size, upload_id, etag (the
                  multipart ETag from IA, or None if skipped), and skipped.
        """
        size, mtime_ns = file_signature(self.path)
        if size == 0:
            raise MultipartError('%s is empty' % self.path)

        state = load_state(self.path)
        remote = {}
        upload_id = None
        part_size = None
        if state_matches(state, self.identifier, self.key, size, mtime_ns):
            part_size = int(state['part_size'])
            try:
                remote = self.list_parts(state['upload_id'])
                upload_id = state['upload_id']
            except S3Error as e:
                if e.code != 'NoSuchUpload':
                    raise
                task = self._check_complete_task(state['upload_id'])
                if task is not None:
                    self._event('saved upload %s was already completed on IA '
                                '(task %s)' % (state['upload_id'],
                                               task.get('task_id')))
                    self._finish_local()
                    return dict(identifier=self.identifier, key=self.key,
                                size=size, upload_id=state['upload_id'],
                                etag=None, skipped=True)
                self._event('saved upload %s no longer exists on IA, '
                            'starting over' % state['upload_id'])
                remove_state(self.path)
        elif state:
            self._event('ignoring saved state for a different file/item, '
                        'starting over')
            remove_state(self.path)

        if upload_id is None:
            existing = self._remote_file()
            if existing is not None and str(existing.get('size')) == str(size):
                self._event('%s already has %s with the same size, checking '
                            'MD5' % (self.identifier, self.key))
                if existing.get('md5') == md5_of_file(self.path):
                    self._event('already on IA with the same MD5, skipping')
                    self._finish_local()
                    return dict(identifier=self.identifier, key=self.key,
                                size=size, upload_id=None, etag=None,
                                skipped=True)
            part_size = choose_part_size(size, self.part_size)
        plan = plan_parts(size, part_size)
        self.progress = Progress(self.key, size, len(plan),
                                 interval=self.progress_interval,
                                 out=self.out, enabled=self.verbose,
                                 part_speeds=self.part_speeds)

        if upload_id is None:
            upload_id = self.initiate(size)
            save_state(self.path, dict(
                version=STATE_VERSION, identifier=self.identifier,
                key=self.key, size=size, mtime_ns=mtime_ns,
                part_size=part_size, upload_id=upload_id,
                created=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())))
            self._event('started upload %s to %s: %s in %d parts of %s, '
                        '%d at a time'
                        % (upload_id, self.identifier, format_size(size),
                           len(plan), format_size(part_size), self.parallel))
        else:
            have = sum(length for number, _, length in plan
                       if remote.get(number, (None, None))[1] == length)
            self._event('resuming upload %s to %s: IA has %d/%d parts (%s of '
                        '%s), checking them against the local file'
                        % (upload_id, self.identifier, len(remote), len(plan),
                           format_size(have), format_size(size)))
        self.upload_id = upload_id

        self.progress.print_status()
        self.progress.start()
        try:
            etags = self._run_parts(upload_id, plan, remote)
        finally:
            self.progress.stop()
        self.progress.print_status()

        # Check that IA has every part, with the right size and MD5.
        listed = self.list_parts(upload_id)
        for number, offset, length in plan:
            if listed.get(number) != (etags[number], length):
                raise MultipartError(
                    'part %d is not on IA as expected (IA has %r, expected '
                    '%r); rerun to resume' % (number, listed.get(number),
                                              (etags[number], length)))

        self._event('all %d parts on IA, completing' % len(plan))
        try:
            etag = self.complete(upload_id, etags.items())
        except S3Error as e:
            # If an earlier attempt got through but its answer was lost,
            # the retry finds no upload. IA's task list tells.
            if not (e.code == 'NoSuchUpload' and
                    self._check_complete_task(upload_id) is not None):
                self._event('complete FAILED: %s' % e)
                if e.code in ('NoSuchUpload', 'InvalidPart',
                              'InvalidPartOrder', 'EntityTooSmall'):
                    # The upload is unusable; start over next time.
                    remove_state(self.path)
                raise
            etag = None
        self._event('complete OK: %s/%s (ETag %s)'
                    % (self.identifier, self.key, etag))
        task = self._find_complete_task(upload_id)
        if task is not None:
            self._event('IA queued task %s (%s) to add the file to the item'
                        % (task.get('task_id'), task.get('status') or
                           task.get('color') or 'queued'))
        else:
            self._event('note: IA task for the completion not listed yet')
        self._event(self.progress.summary())
        self._finish_local()
        return dict(identifier=self.identifier, key=self.key, size=size,
                    upload_id=upload_id, etag=etag, skipped=False)


# --------------------------------------------------------------------------
# Configuration shared by tubeup and the standalone CLI
# --------------------------------------------------------------------------

def _env_bool(value):
    return str(value).strip().lower() in ('1', 'true', 'yes', 'on')


class MultipartConfig(object):
    """
    Settings for multipart uploads in tubeup. Read from TUBEUP_MULTIPART*
    environment variables by from_env().
    """

    ENV = {
        'enabled': ('TUBEUP_MULTIPART', _env_bool),
        'threshold': ('TUBEUP_MULTIPART_THRESHOLD', parse_size),
        'part_size': ('TUBEUP_MULTIPART_PART_SIZE', parse_size),
        'parallel': ('TUBEUP_MULTIPART_PARALLEL', int),
        'retries': ('TUBEUP_MULTIPART_RETRIES', int),
        'min_speed': ('TUBEUP_MULTIPART_MIN_SPEED', parse_size),
        'min_speed_time': ('TUBEUP_MULTIPART_MIN_SPEED_TIME', int),
        'min_speed_ratio': ('TUBEUP_MULTIPART_MIN_SPEED_RATIO', float),
        'slow_retries': ('TUBEUP_MULTIPART_SLOW_RETRIES', int),
        'reroll_speed': ('TUBEUP_MULTIPART_REROLL_SPEED', parse_size),
        'reroll_time': ('TUBEUP_MULTIPART_REROLL_TIME', int),
        'rerolls': ('TUBEUP_MULTIPART_REROLLS', int),
        'slow_ia_after': ('TUBEUP_MULTIPART_SLOW_IA_AFTER', int),
        'slow_ia_time': ('TUBEUP_MULTIPART_SLOW_IA_TIME', int),
        'read_timeout': ('TUBEUP_MULTIPART_TIMEOUT', int),
        'slowdown_budget': ('TUBEUP_MULTIPART_SLOWDOWN_BUDGET', int),
        'check_limit': ('TUBEUP_MULTIPART_CHECK_LIMIT', _env_bool),
        'check_limit_max_wait': ('TUBEUP_MULTIPART_CHECK_LIMIT_MAX_WAIT', int),
        'progress_interval': ('TUBEUP_MULTIPART_PROGRESS_INTERVAL', int),
    }

    def __init__(self, enabled=False, threshold=DEFAULT_THRESHOLD,
                 part_size=DEFAULT_PART_SIZE, parallel=DEFAULT_PARALLEL,
                 retries=DEFAULT_RETRIES, min_speed=DEFAULT_MIN_SPEED,
                 min_speed_time=DEFAULT_MIN_SPEED_TIME,
                 min_speed_ratio=DEFAULT_MIN_SPEED_RATIO,
                 slow_retries=DEFAULT_SLOW_RETRIES,
                 reroll_speed=DEFAULT_REROLL_SPEED,
                 reroll_time=DEFAULT_REROLL_TIME, rerolls=DEFAULT_REROLLS,
                 slow_ia_after=DEFAULT_SLOW_IA_AFTER,
                 slow_ia_time=DEFAULT_SLOW_IA_TIME,
                 read_timeout=DEFAULT_READ_TIMEOUT,
                 progress_interval=DEFAULT_PROGRESS_INTERVAL,
                 slowdown_budget=DEFAULT_SLOWDOWN_BUDGET, check_limit=True,
                 check_limit_max_wait=DEFAULT_CHECK_LIMIT_MAX_WAIT):
        self.enabled = enabled
        self.threshold = threshold
        self.part_size = part_size
        self.parallel = parallel
        self.retries = retries
        self.min_speed = min_speed
        self.min_speed_time = min_speed_time
        self.min_speed_ratio = min_speed_ratio
        self.slow_retries = slow_retries
        self.reroll_speed = reroll_speed
        self.reroll_time = reroll_time
        self.rerolls = rerolls
        self.slow_ia_after = slow_ia_after
        self.slow_ia_time = slow_ia_time
        self.read_timeout = read_timeout
        self.progress_interval = progress_interval
        self.slowdown_budget = slowdown_budget
        self.check_limit = check_limit
        self.check_limit_max_wait = check_limit_max_wait

    @classmethod
    def from_env(cls, environ=None, **overrides):
        """
        Build a config from the environment. Keyword arguments that aren't
        None win over the environment.
        """
        environ = os.environ if environ is None else environ
        kwargs = {}
        for name, (var, convert) in cls.ENV.items():
            if environ.get(var, '').strip():
                try:
                    kwargs[name] = convert(environ[var])
                except ValueError:
                    raise ValueError('Invalid %s: %r' % (var, environ[var]))
        for name, value in overrides.items():
            if value is not None:
                kwargs[name] = value
        return cls(**kwargs)

    def uploader_kwargs(self):
        return dict(part_size=self.part_size, parallel=self.parallel,
                    retries=self.retries, min_speed=self.min_speed,
                    min_speed_time=self.min_speed_time,
                    min_speed_ratio=self.min_speed_ratio,
                    slow_retries=self.slow_retries,
                    reroll_speed=self.reroll_speed,
                    reroll_time=self.reroll_time, rerolls=self.rerolls,
                    slow_ia_after=self.slow_ia_after,
                    slow_ia_time=self.slow_ia_time,
                    timeout=(DEFAULT_CONNECT_TIMEOUT, self.read_timeout),
                    progress_interval=self.progress_interval,
                    slowdown_budget=self.slowdown_budget,
                    check_limit=self.check_limit,
                    check_limit_max_wait=self.check_limit_max_wait)


# --------------------------------------------------------------------------
# Standalone CLI
# --------------------------------------------------------------------------

def _parse_metadata(pairs):
    metadata = {}
    for pair in pairs or []:
        key, sep, value = pair.partition(':')
        if not sep or not key or not value:
            raise ValueError('Metadata must be key:value, got %r' % pair)
        if key in metadata:
            if not isinstance(metadata[key], list):
                metadata[key] = [metadata[key]]
            metadata[key].append(value)
        else:
            metadata[key] = value
    return metadata


def main(argv=None):
    # TUBEUP_MULTIPART_* environment variables set the defaults, so the
    # same settings apply to tubeup and to this CLI. Flags win.
    try:
        env = MultipartConfig.from_env()
    except ValueError as e:
        print('[multipart] ERROR: %s' % e, file=sys.stderr, flush=True)
        return 2
    parser = argparse.ArgumentParser(
        prog='python -m tubeup.multipart',
        description='Resumable, parallel multipart upload of one file to an '
                    'Internet Archive item. Rerun the same command to resume '
                    'an interrupted upload. Defaults come from the '
                    'TUBEUP_MULTIPART_PART_SIZE, _PARALLEL, _RETRIES, '
                    '_MIN_SPEED, _MIN_SPEED_TIME, _MIN_SPEED_RATIO, '
                    '_SLOW_RETRIES, _TIMEOUT, _SLOWDOWN_BUDGET, _CHECK_LIMIT, '
                    '_CHECK_LIMIT_MAX_WAIT and '
                    '_PROGRESS_INTERVAL environment variables, if set.')
    parser.add_argument('identifier', help='IA item identifier')
    parser.add_argument('file', help='local file to upload')
    parser.add_argument('--config', help='internetarchive config file '
                        '(default: IA_CONFIG_FILE or the usual locations)')
    parser.add_argument('--key', help='file name in the item '
                        '(default: the local basename)')
    parser.add_argument('--metadata', action='append', metavar='KEY:VALUE',
                        help='item metadata, used if the item is created by '
                             'this upload (repeatable)')
    parser.add_argument('--part-size', type=parse_size,
                        default=env.part_size,
                        help='part size, e.g. 256M (default: %(default)s bytes)')
    parser.add_argument('--parallel', type=int, default=env.parallel,
                        help='parts in flight (default: %(default)s)')
    parser.add_argument('--retries', type=int, default=env.retries,
                        help='retries per request (default: %(default)s)')
    parser.add_argument('--min-speed', type=parse_size,
                        default=env.min_speed,
                        help='resend a part that is slower than this many '
                             'bytes/s, e.g. 256K; 0 disables '
                             '(default: %(default)s)')
    parser.add_argument('--min-speed-time', type=int,
                        default=env.min_speed_time,
                        help='seconds over which --min-speed is measured '
                             '(default: %(default)s)')
    parser.add_argument('--min-speed-ratio', type=float,
                        default=env.min_speed_ratio,
                        help='also resend a part that is slower than this '
                             'fraction of the median speed of recent parts; '
                             '0 disables (default: %(default)s)')
    parser.add_argument('--slow-retries', type=int,
                        default=env.slow_retries,
                        help='slow aborts in a row after which a part is '
                             'sent without the speed check '
                             '(default: %(default)s)')
    parser.add_argument('--reroll-speed', type=parse_size,
                        default=env.reroll_speed,
                        help='reconnect at once if a part is slower than '
                             'this many bytes/s early on, e.g. 1.5M; 0 '
                             'disables (default: %(default)s)')
    parser.add_argument('--reroll-time', type=int, default=env.reroll_time,
                        help='seconds into a part when --reroll-speed is '
                             'checked (default: %(default)s)')
    parser.add_argument('--rerolls', type=int, default=env.rerolls,
                        help='slow-start reconnects per part '
                             '(default: %(default)s)')
    parser.add_argument('--slow-ia-after', type=int,
                        default=env.slow_ia_after,
                        help='failed slow-start checks in a row after which '
                             'IA counts as slow for everyone: no reconnects '
                             'and a lower minimum speed for a while; 0 '
                             'disables (default: %(default)s)')
    parser.add_argument('--slow-ia-time', type=int, default=env.slow_ia_time,
                        help='seconds such a slow period lasts '
                             '(default: %(default)s)')
    parser.add_argument('--timeout', type=int, default=env.read_timeout,
                        help='socket read/write timeout in seconds '
                             '(default: %(default)s)')
    parser.add_argument('--progress-interval', type=int,
                        default=env.progress_interval,
                        help='seconds between status lines '
                             '(default: %(default)s)')
    parser.add_argument('--slowdown-budget', type=int,
                        default=env.slowdown_budget,
                        help='seconds one request may wait for a busy IA '
                             '(503 SlowDown, over-limit) before failing '
                             '(default: %(default)s)')
    parser.add_argument('--check-limit', dest='check_limit',
                        action='store_true', default=env.check_limit,
                        help="ask IA's check_limit before sending a part "
                             '(default: %(default)s)')
    parser.add_argument('--no-check-limit', dest='check_limit',
                        action='store_false')
    parser.add_argument('--check-limit-max-wait', type=int,
                        default=env.check_limit_max_wait,
                        help='send anyway after waiting this many seconds '
                             'for check_limit (default: %(default)s)')
    parser.add_argument('--no-derive', action='store_true',
                        help="don't queue IA's derive task")
    parser.add_argument('--keep-old-version', action='store_true',
                        help='keep a replaced file in the item history')
    parser.add_argument('--delete', dest='delete', action='store_true',
                        default=False,
                        help='delete the local file after a verified upload')
    parser.add_argument('--no-delete', dest='delete', action='store_false',
                        help='keep the local file (the default)')
    parser.add_argument('--abort', action='store_true',
                        help='abort the saved upload of this file and '
                             'remove its state file')
    parser.add_argument('-q', '--quiet', action='store_true',
                        help='only print errors')
    args = parser.parse_args(argv)

    import internetarchive
    session = internetarchive.get_session(config_file=args.config)
    if not session.access_key or not session.secret_key:
        parser.error('No IA-S3 keys found; pass --config or run '
                     '`ia configure`')

    uploader = MultipartUploader(
        args.identifier, args.file, session.access_key, session.secret_key,
        key=args.key, metadata=_parse_metadata(args.metadata),
        part_size=args.part_size, parallel=args.parallel,
        retries=args.retries, min_speed=args.min_speed,
        min_speed_time=args.min_speed_time,
        min_speed_ratio=args.min_speed_ratio, slow_retries=args.slow_retries,
        reroll_speed=args.reroll_speed, reroll_time=args.reroll_time,
        rerolls=args.rerolls, slow_ia_after=args.slow_ia_after,
        slow_ia_time=args.slow_ia_time,
        timeout=(DEFAULT_CONNECT_TIMEOUT, args.timeout),
        progress_interval=args.progress_interval,
        slowdown_budget=args.slowdown_budget, check_limit=args.check_limit,
        check_limit_max_wait=args.check_limit_max_wait,
        queue_derive=not args.no_derive,
        keep_old_version=args.keep_old_version, delete=args.delete,
        verbose=not args.quiet)

    def on_sigterm(signum, frame):
        raise KeyboardInterrupt()

    # Jenkins stops a build with SIGTERM; exit like on Ctrl-C, keeping the
    # state file so the next run resumes.
    signal.signal(signal.SIGTERM, on_sigterm)

    try:
        if args.abort:
            state = load_state(args.file)
            if not state or not state.get('upload_id'):
                print('No saved upload for %s' % args.file, file=sys.stderr)
                return 1
            uploader.abort(state['upload_id'])
            remove_state(args.file)
            print('Aborted upload %s' % state['upload_id'])
            return 0
        result = uploader.upload()
    except KeyboardInterrupt:
        print('[multipart] interrupted; rerun the same command to resume',
              file=sys.stderr, flush=True)
        return 130
    except Exception as e:
        print('[multipart] ERROR: %s: %s' % (type(e).__name__, e),
              file=sys.stderr, flush=True)
        return 1
    print('https://archive.org/details/%s' % result['identifier'], flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
