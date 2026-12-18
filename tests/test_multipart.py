import hashlib
import io
import json
import os
import re
import shutil
import tempfile
import threading
import unittest
from unittest.mock import patch

import requests_mock

from tubeup import multipart
from tubeup.multipart import (
    MultipartConfig, MultipartError, MultipartUploader, PartReader, Progress,
    LowSpeedError, PartSpeeds, S3Error, SlowIA, build_complete_xml, choose_part_size,
    load_state, parse_error, parse_list_parts, parse_size, plan_parts,
    save_state, state_matches, state_path_for, MiB, GiB)
from tubeup.TubeUp import TubeUp


current_path = os.path.dirname(os.path.realpath(__file__))
NS = 'http://s3.amazonaws.com/doc/2006-03-01/'
S3_URL = re.compile(r'^https://s3\.us\.archive\.org/')
METADATA_URL = re.compile(r'^https://archive\.org/metadata/')
TASKS_URL = 'https://archive.org/services/tasks.php'


class FakeClock(object):
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class FakeS3(object):
    """
    A small in-memory IA-S3 multipart endpoint for requests_mock.
    """

    def __init__(self, upload_id='upload-1'):
        self.next_upload_id = upload_id
        self.uploads = {}          # upload_id -> {part_number: bytes}
        self.completed = {}        # key -> bytes
        self.complete_tasks = []   # catalog tasks queued by completions
        self.requests = []         # (method, query dict, headers)
        self.part_puts = []        # part numbers, in order received
        self.slowdown_next = 0
        self.over_limit = []       # check_limit answers to give, then 0
        self.limit_checks = 0
        self.complete_body = None
        self.lock = threading.Lock()

    def install(self, m):
        m.register_uri(requests_mock.ANY, S3_URL, text=self.handle)
        m.get(TASKS_URL, json=self.tasks)

    def tasks(self, request, context):
        return {'success': True,
                'value': {'catalog': self.complete_tasks, 'history': []}}

    def _xml(self, context, status, body):
        context.status_code = status
        context.headers['Content-Type'] = 'application/xml'
        return body

    def _error(self, context, status, code, message='error'):
        return self._xml(
            context, status,
            "<?xml version='1.0' encoding='UTF-8'?><Error><Code>%s</Code>"
            "<Message>%s</Message></Error>" % (code, message))

    def handle(self, request, context):
        qs = request.qs
        if 'check_limit' in qs:
            with self.lock:
                self.limit_checks += 1
                over = self.over_limit.pop(0) if self.over_limit else 0
            context.headers['Content-Type'] = 'application/json'
            return json.dumps({'over_limit': over})
        with self.lock:
            self.requests.append((request.method, dict(qs),
                                  dict(request.headers)))
            if self.slowdown_next:
                self.slowdown_next -= 1
                return self._error(context, 503, 'SlowDown',
                                   'Please reduce your request rate.')
        key = request.path.split('/', 2)[-1]
        if request.method == 'POST' and 'uploads' in qs:
            upload_id = self.next_upload_id
            self.uploads[upload_id] = {}
            return self._xml(
                context, 200,
                '<InitiateMultipartUploadResult xmlns="%s"><Bucket>b</Bucket>'
                '<Key>%s</Key><UploadId>%s</UploadId>'
                '</InitiateMultipartUploadResult>' % (NS, key, upload_id))
        upload_id = (qs.get('uploadid') or [None])[0]
        if upload_id not in self.uploads:
            return self._error(context, 404, 'NoSuchUpload')
        parts = self.uploads[upload_id]
        if request.method == 'PUT':
            number = int(qs['partnumber'][0])
            body = request.body
            if hasattr(body, 'read'):
                body = body.read()
            elif not isinstance(body, bytes):
                body = b''.join(body)
            with self.lock:
                self.part_puts.append(number)
                parts[number] = body
            context.headers['ETag'] = '"%s"' % hashlib.md5(body).hexdigest()
            context.status_code = 200
            return ''
        if request.method == 'GET':
            xml = ['<ListPartsResult xmlns="%s">' % NS]
            for number in sorted(parts):
                xml.append('<Part><PartNumber>%d</PartNumber><ETag>"%s"</ETag>'
                           '<Size>%d</Size></Part>'
                           % (number, hashlib.md5(parts[number]).hexdigest(),
                              len(parts[number])))
            xml.append('<IsTruncated>false</IsTruncated></ListPartsResult>')
            return self._xml(context, 200, ''.join(xml))
        if request.method == 'POST':
            self.complete_body = request.body
            data = b''.join(parts[n] for n in sorted(parts))
            self.completed[key] = data
            del self.uploads[upload_id]
            self.complete_tasks.append({
                'task_id': 42, 'cmd': 'archive.php', 'color': 'green',
                'status': 'queued',
                'args': {'complete_multipart_upload_id': upload_id,
                         'complete_multipart_upload_filename': key}})
            return self._xml(
                context, 200,
                '<CompleteMultipartUploadResult xmlns="%s"><Location>x'
                '</Location><Bucket>b</Bucket><Key>%s</Key><ETag>"abc-%d"'
                '</ETag></CompleteMultipartUploadResult>'
                % (NS, key, len(parts)))
        if request.method == 'DELETE':
            del self.uploads[upload_id]
            context.status_code = 204
            return ''
        return self._error(context, 400, 'BadRequest')


class MultipartHelperTests(unittest.TestCase):

    def test_parse_size(self):
        self.assertEqual(parse_size('100M'), 100 * MiB)
        self.assertEqual(parse_size('1G'), GiB)
        self.assertEqual(parse_size('1.5GiB'), int(1.5 * GiB))
        self.assertEqual(parse_size('256k'), 256 * 1024)
        self.assertEqual(parse_size('1048576'), 1048576)
        self.assertEqual(parse_size(42), 42)
        with self.assertRaises(ValueError):
            parse_size('lots')

    def test_plan_parts(self):
        self.assertEqual(plan_parts(25, 10),
                         [(1, 0, 10), (2, 10, 10), (3, 20, 5)])
        self.assertEqual(plan_parts(20, 10), [(1, 0, 10), (2, 10, 10)])
        self.assertEqual(plan_parts(3, 10), [(1, 0, 3)])
        with self.assertRaises(ValueError):
            plan_parts(0, 10)

    def test_choose_part_size(self):
        self.assertEqual(choose_part_size(28 * GiB, 100 * MiB), 100 * MiB)
        # Raised to the S3 minimum.
        self.assertEqual(choose_part_size(GiB, MiB), 5 * MiB)
        # Raised so there are at most 10000 parts.
        size = choose_part_size(2000 * GiB, 100 * MiB)
        self.assertLessEqual(len(plan_parts(2000 * GiB, size)), 10000)
        self.assertEqual(size % MiB, 0)

    def test_state_matches(self):
        state = dict(version=1, identifier='item', key='v.mp4', size=100,
                     mtime_ns=5, part_size=100 * MiB, upload_id='u')
        self.assertTrue(state_matches(state, 'item', 'v.mp4', 100, 5))
        self.assertFalse(state_matches(state, 'other', 'v.mp4', 100, 5))
        self.assertFalse(state_matches(state, 'item', 'w.mp4', 100, 5))
        self.assertFalse(state_matches(state, 'item', 'v.mp4', 101, 5))
        self.assertFalse(state_matches(state, 'item', 'v.mp4', 100, 6))
        self.assertFalse(state_matches(None, 'item', 'v.mp4', 100, 5))
        self.assertFalse(state_matches(dict(state, upload_id=''),
                                       'item', 'v.mp4', 100, 5))
        self.assertFalse(state_matches(dict(state, version=2),
                                       'item', 'v.mp4', 100, 5))
        self.assertFalse(state_matches({'version': 1}, 'item', 'v.mp4', 100, 5))

    def test_state_roundtrip(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        path = os.path.join(tmp, 'v.mp4')
        self.assertIsNone(load_state(path))
        save_state(path, {'version': 1, 'upload_id': 'u'})
        self.assertTrue(os.path.exists(path + '.ia-multipart.json'))
        self.assertEqual(load_state(path)['upload_id'], 'u')
        with open(state_path_for(path), 'w') as f:
            f.write('{not json')
        self.assertIsNone(load_state(path))

    def test_build_complete_xml(self):
        xml = build_complete_xml([(2, 'BBB'), (1, '"aaa"')])
        self.assertEqual(
            xml,
            '<CompleteMultipartUpload>'
            '<Part><PartNumber>1</PartNumber><ETag>"aaa"</ETag></Part>'
            '<Part><PartNumber>2</PartNumber><ETag>"bbb"</ETag></Part>'
            '</CompleteMultipartUpload>')

    def test_parse_list_parts(self):
        xml = ('<ListPartsResult xmlns="%s"><Bucket>b</Bucket>'
               '<NextPartNumberMarker>2</NextPartNumberMarker>'
               '<IsTruncated>true</IsTruncated>'
               '<Part><PartNumber>1</PartNumber><ETag>"AA"</ETag>'
               '<Size>10</Size></Part>'
               '<Part><PartNumber>2</PartNumber><ETag>"bb"</ETag>'
               '<Size>5</Size></Part></ListPartsResult>' % NS)
        parts, truncated, marker = parse_list_parts(xml)
        self.assertEqual(parts, {1: ('aa', 10), 2: ('bb', 5)})
        self.assertTrue(truncated)
        self.assertEqual(marker, '2')
        # IA leaves out IsTruncated when there are no parts.
        parts, truncated, marker = parse_list_parts(
            '<ListPartsResult xmlns="%s"><MaxParts>1000</MaxParts>'
            '</ListPartsResult>' % NS)
        self.assertEqual((parts, truncated, marker), ({}, False, None))

    def test_parse_error(self):
        self.assertEqual(
            parse_error("<?xml version='1.0' encoding='UTF-8'?><Error>"
                        "<Code>SlowDown</Code><Message>Please reduce"
                        "</Message></Error>"),
            ('SlowDown', 'Please reduce'))
        self.assertIsNone(parse_error(''))
        self.assertIsNone(parse_error(
            '<CompleteMultipartUploadResult></CompleteMultipartUploadResult>'))

    def test_config_from_env(self):
        config = MultipartConfig.from_env({
            'TUBEUP_MULTIPART': '1',
            'TUBEUP_MULTIPART_THRESHOLD': '2G',
            'TUBEUP_MULTIPART_PART_SIZE': '50M',
            'TUBEUP_MULTIPART_PARALLEL': '8',
            'TUBEUP_MULTIPART_MIN_SPEED': '1M',
            'TUBEUP_MULTIPART_REROLL_SPEED': '1.5M',
            'TUBEUP_MULTIPART_REROLL_TIME': '30',
            'TUBEUP_MULTIPART_REROLLS': '4',
            'TUBEUP_MULTIPART_SLOW_IA_AFTER': '8',
            'TUBEUP_MULTIPART_SLOW_IA_TIME': '300',
        }, parallel=2)
        self.assertTrue(config.enabled)
        self.assertEqual(config.threshold, 2 * GiB)
        self.assertEqual(config.part_size, 50 * MiB)
        self.assertEqual(config.parallel, 2)
        self.assertEqual(config.min_speed, MiB)
        self.assertEqual(config.reroll_speed, 1536 * 1024)
        self.assertEqual(config.reroll_time, 30)
        self.assertEqual(config.rerolls, 4)
        self.assertEqual(config.uploader_kwargs()['rerolls'], 4)
        self.assertEqual(config.uploader_kwargs()['slow_ia_after'], 8)
        self.assertEqual(config.uploader_kwargs()['slow_ia_time'], 300)
        self.assertFalse(MultipartConfig.from_env({}).enabled)
        self.assertFalse(
            MultipartConfig.from_env({'TUBEUP_MULTIPART': '0'}).enabled)
        with self.assertRaises(ValueError):
            MultipartConfig.from_env({'TUBEUP_MULTIPART_PARALLEL': 'x'})

    def test_parse_metadata_repeated_keys(self):
        self.assertEqual(
            multipart._parse_metadata(['title:a: b', 'subject:x',
                                       'subject:y', 'subject:z']),
            {'title': 'a: b', 'subject': ['x', 'y', 'z']})


class PartReaderTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.path = os.path.join(self.tmp, 'f.bin')
        with open(self.path, 'wb') as f:
            f.write(bytes(range(256)) * 400)

    def test_reads_only_its_range(self):
        seen = []
        with PartReader(self.path, 100, 1000, on_read=seen.append) as r:
            self.assertEqual(len(r), 1000)
            data = r.read(600) + r.read()
            self.assertEqual(r.read(), b'')
            r.seek(0)
            self.assertEqual(b''.join(iter(r)), data)
        with open(self.path, 'rb') as f:
            f.seek(100)
            self.assertEqual(data, f.read(1000))
        self.assertEqual(sum(seen), 2000)

    def test_low_speed_raises(self):
        clock = FakeClock()
        r = PartReader(self.path, 0, 100000, min_speed=100,
                       min_speed_time=10, clock=clock)
        self.addCleanup(r.close)
        for _ in range(9):
            clock.now += 1
            r.read(50)   # 50 B/s, but less than a full window yet
        clock.now += 1
        with self.assertRaises(LowSpeedError) as cm:
            r.read(50)
        self.assertIn('slow: 0.00 MiB/s for 10s', str(cm.exception))

    def test_fast_enough_does_not_raise(self):
        clock = FakeClock()
        r = PartReader(self.path, 0, 100000, min_speed=100,
                       min_speed_time=10, clock=clock)
        self.addCleanup(r.close)
        for _ in range(30):
            clock.now += 1
            r.read(200)


    def reroll_reader(self, clock):
        r = PartReader(self.path, 0, 100000, reroll_speed=100,
                       reroll_time=20, clock=clock)
        self.addCleanup(r.close)
        return r

    def test_slow_start_raises_reroll(self):
        clock = FakeClock()
        r = self.reroll_reader(clock)
        r.read(5000)          # the socket buffer filling up at once
        for _ in range(19):
            clock.now += 1
            r.read(50)        # then 50 B/s
        clock.now += 1
        with self.assertRaises(LowSpeedError) as cm:
            r.read(50)
        self.assertTrue(cm.exception.reroll)
        self.assertEqual(cm.exception.seconds, 16)
        self.assertIn('slow start: 0.00 MiB/s over 16s', str(cm.exception))

    def test_stall_through_grace_is_measured_over_the_whole_window(self):
        clock = FakeClock()
        r = self.reroll_reader(clock)
        clock.now += 1
        r.read(5000)          # the buffer fills, then nothing for 20s
        clock.now += 20
        with self.assertRaises(LowSpeedError) as cm:
            r.read(50)
        self.assertTrue(cm.exception.reroll)
        self.assertEqual(cm.exception.seconds, 20)

    def test_start_check_reports_its_result(self):
        for speed, ok in ((200, True), (50, False)):
            clock = FakeClock()
            seen = []
            r = PartReader(self.path, 0, 100000, reroll_speed=100,
                           reroll_time=20, clock=clock,
                           on_start=lambda *a: seen.append(a))
            self.addCleanup(r.close)
            try:
                for _ in range(25):
                    clock.now += 1
                    r.read(speed)
            except LowSpeedError:
                pass
            self.assertEqual(seen, [(speed, ok)])

    def test_fast_start_is_checked_only_once(self):
        clock = FakeClock()
        r = self.reroll_reader(clock)
        for _ in range(25):
            clock.now += 1
            r.read(200)
        for _ in range(100):  # slow later on: not this check's business
            clock.now += 1
            r.read(1)

    def test_seek_restarts_the_start_check(self):
        clock = FakeClock()
        r = self.reroll_reader(clock)
        for _ in range(19):
            clock.now += 1
            r.read(10)
        r.seek(0)             # a rewind, e.g. for a redirect
        for _ in range(19):
            clock.now += 1
            r.read(200)
        clock.now += 1
        r.read(200)


class SlowPartRuleTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.path = os.path.join(self.tmp, 'f.bin')
        with open(self.path, 'wb') as f:
            f.truncate(16 * MiB)

    def send(self, speeds, bytes_per_second, seconds=12):
        """Read at a steady speed with a fake clock; return the error."""
        clock = FakeClock()
        reader = PartReader(self.path, 0, 16 * MiB, min_speed=speeds.threshold,
                            min_speed_time=10, clock=clock)
        self.addCleanup(reader.close)
        try:
            for _ in range(seconds):
                clock.now += 1
                reader.read(bytes_per_second)
        except LowSpeedError as e:
            return e
        return None

    def test_floor_only_until_enough_parts(self):
        speeds = PartSpeeds(floor=100, ratio=0.5, min_parts=2)
        speeds.add(100000)   # one part is not enough for a median
        self.assertEqual(speeds.threshold(), (100, None))
        self.assertIsNone(self.send(speeds, 1000))
        error = self.send(speeds, 50)
        self.assertEqual(error.threshold, 100)
        self.assertIn('(threshold 0.00 MiB/s)', str(error))

    def test_relative_threshold(self):
        speeds = PartSpeeds(floor=100, ratio=0.5, min_parts=2)
        speeds.add(10 * MiB)
        speeds.add(20 * MiB)
        self.assertEqual(speeds.median(), 15 * MiB)
        self.assertEqual(speeds.threshold()[0], 7.5 * MiB)
        error = self.send(speeds, MiB)
        self.assertEqual(
            str(error),
            'slow: 1.00 MiB/s for 10s (threshold 7.50 MiB/s = 0.50 x median '
            '15.00 MiB/s)')

    def test_relative_never_below_floor(self):
        speeds = PartSpeeds(floor=MiB, ratio=0.5, min_parts=2)
        speeds.add(100)
        speeds.add(100)
        self.assertEqual(speeds.threshold(), (MiB, None))

    def test_ratio_zero_disables_relative_check(self):
        speeds = PartSpeeds(floor=100, ratio=0, min_parts=2)
        speeds.add(10 * MiB)
        speeds.add(20 * MiB)
        self.assertEqual(speeds.threshold(), (100, None))
        self.assertIsNone(self.send(speeds, 1000))

    def test_median_uses_recent_parts(self):
        speeds = PartSpeeds(history=3, min_parts=1)
        for speed in (1, 100, 200, 300):
            speeds.add(speed)
        self.assertEqual(speeds.median(), 200)

    def test_slow_retries_cap_with_relative_rule(self):
        uploads = []
        clock = FakeClock()
        tmp = self.tmp
        path = os.path.join(tmp, 'video.mp4')
        with open(path, 'wb') as f:
            f.write(os.urandom(4000))

        class Slow(PartReader):
            def read(self, size=-1):
                if self.min_speed:
                    threshold, why = self._threshold()
                    raise LowSpeedError(1, 60, threshold, why)
                return PartReader.read(self, size)

        def make_reader(*args, **kwargs):
            uploads.append(bool(kwargs['min_speed']))
            return Slow(*args, **kwargs)

        out = io.StringIO()
        s3 = FakeS3()
        with patch.object(multipart, 'MIN_PART_SIZE', 1), \
                patch.object(multipart, 'PartReader', make_reader):
            uploader = MultipartUploader(
                'test-item', path, 'a', 's', part_size=4000, parallel=1,
                min_speed=1, min_speed_ratio=0.33, slow_retries=2,
                progress_interval=0, out=out, sleep=lambda s: None,
                clock=clock)
            for speed in (8 * MiB, 7 * MiB, 9 * MiB):
                uploader.part_speeds.add(speed)
            with requests_mock.Mocker() as m:
                s3.install(m)
                m.get(METADATA_URL, json={})
                uploader.upload()
        self.assertEqual(uploads, [True, True, False])
        self.assertIn('part 1 slow: 0.00 MiB/s for 60s (threshold 2.64 MiB/s '
                      '= 0.33 x median 8.00 MiB/s), resending (retry 1/30)',
                      out.getvalue())
        out = out.getvalue()
        self.assertIn('part 1 was slow 2 times in a row', out)
        self.assertLess(out.index('resending (retry 2/30)'),
                        out.index('part 1 was slow 2 times in a row'))


class SlowIATests(unittest.TestCase):
    def test_slow_period_after_misses_in_a_row(self):
        clock = FakeClock()
        w = SlowIA(after=3, duration=600, clock=clock)
        self.assertIsNone(w.record(100, False))
        self.assertIsNone(w.record(300, False))
        self.assertIsNone(w.record(900, True))   # a good one resets the count
        self.assertIsNone(w.record(100, False))
        self.assertIsNone(w.record(300, False))
        self.assertFalse(w.active())
        self.assertEqual(w.record(200, False), 200)
        self.assertTrue(w.active())
        self.assertEqual(w.periods, 1)
        self.assertIsNone(w.record(10, False))   # not counted while active
        self.assertEqual(w.floor(256), (100, 'IA slow: 0.5 x 0.00 MiB/s'))
        self.assertIsNone(w.floor(50))           # never raises the floor
        clock.now += 600
        self.assertFalse(w.active())
        # The lower floor outlasts the period, until a connection is fast.
        self.assertEqual(w.floor(256), (100, 'IA slow: 0.5 x 0.00 MiB/s'))
        self.assertIsNone(w.record(100, False))
        self.assertIsNone(w.record(900, True))
        self.assertIsNone(w.floor(256))
        self.assertIsNone(w.record(100, False))
        self.assertIsNone(w.record(100, False))
        self.assertEqual(w.record(100, False), 100)
        self.assertEqual(w.periods, 2)

    def test_disabled(self):
        w = SlowIA(after=0)
        for _ in range(20):
            self.assertIsNone(w.record(1, False))
        self.assertFalse(w.active())


class ProgressTests(unittest.TestCase):

    def test_status_line(self):
        clock = FakeClock()
        out = io.StringIO()
        p = Progress('v1.mp4', 10 * GiB, 100, out=out, clock=clock)
        p.part_resumed(GiB)
        p.part_started(2)
        p.add_sent(2, 512 * MiB)
        p.part_finished(2, 512 * MiB)
        p.part_started(3)
        p.add_sent(3, 512 * MiB)
        p.part_failed(3, slow=True)
        p.part_started(3)
        p.add_sent(3, 256 * MiB)
        clock.now += 64
        p.print_status()
        line = out.getvalue()
        self.assertTrue(line.endswith('\n'))
        self.assertNotIn('\r', line)
        self.assertEqual(
            line,
            '[multipart 0:01:04] v1.mp4  1.75/10.00 GiB (17.5%)  20.00 MiB/s now, '
            '12.00 MiB/s avg  ETA 11m44s  parts 2/100 (1 active)  '
            'retries 1 (1 slow)  resumed 1.0 GiB\n')


class MultipartUploaderTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.path = os.path.join(self.tmp, 'video.mp4')
        self.data = os.urandom(25000)
        with open(self.path, 'wb') as f:
            f.write(self.data)
        patcher = patch.object(multipart, 'MIN_PART_SIZE', 1)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.out = io.StringIO()

    def uploader(self, **kwargs):
        kwargs.setdefault('part_size', 10000)
        kwargs.setdefault('parallel', 2)
        kwargs.setdefault('progress_interval', 0)
        return MultipartUploader('test-item', self.path, 'access', 'secret',
                                 out=self.out, sleep=lambda s: None,
                                 **kwargs)

    def mock(self, m, s3, files=None):
        s3.install(m)
        m.get(METADATA_URL, json={'result': files or []})

    def test_fresh_upload(self):
        s3 = FakeS3()
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            result = self.uploader(
                metadata={'collection': 'test_collection',
                          'subject': ['a', 'b']}).upload()
        self.assertEqual(s3.completed['video.mp4'], self.data)
        self.assertEqual(sorted(s3.part_puts), [1, 2, 3])
        self.assertEqual(result['etag'], 'abc-3')
        self.assertFalse(result['skipped'])
        self.assertFalse(os.path.exists(state_path_for(self.path)))
        self.assertTrue(os.path.exists(self.path))

        method, qs, headers = s3.requests[0]
        self.assertEqual(method, 'POST')
        self.assertIn('uploads', qs)
        self.assertEqual(headers['x-archive-auto-make-bucket'], '1')
        self.assertEqual(headers['x-archive-meta00-collection'],
                         'test_collection')
        self.assertEqual(headers['x-archive-meta00-subject'], 'a')
        self.assertEqual(headers['x-archive-meta01-subject'], 'b')
        self.assertEqual(headers['x-archive-size-hint'], '25000')
        for method, qs, headers in s3.requests:
            if method == 'PUT':
                self.assertIn('Content-MD5', headers)
                self.assertNotIn('Transfer-Encoding', headers)
        self.assertIn(b'<PartNumber>3</PartNumber>', s3.complete_body)

        out = self.out.getvalue()
        self.assertIn('started upload upload-1 to test-item', out)
        self.assertIn('complete OK', out)
        self.assertIn('IA queued task 42', out)
        self.assertNotIn('secret', out)

    def test_delete_after_upload(self):
        s3 = FakeS3()
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            self.uploader(delete=True).upload()
        self.assertFalse(os.path.exists(self.path))

    def test_resume_skips_parts_ia_has(self):
        s3 = FakeS3()
        s3.uploads['old'] = {1: self.data[:10000],
                             2: b'x' * 10000}   # corrupt part 2
        st = os.stat(self.path)
        save_state(self.path, dict(
            version=1, identifier='test-item', key='video.mp4', size=25000,
            mtime_ns=st.st_mtime_ns, part_size=10000, upload_id='old'))
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            # A different part size setting doesn't matter on resume.
            result = self.uploader(part_size=5000).upload()
        self.assertEqual(sorted(s3.part_puts), [2, 3])
        self.assertEqual(result['upload_id'], 'old')
        self.assertEqual(s3.completed['video.mp4'], self.data)
        self.assertIn('resuming upload old', self.out.getvalue())
        self.assertIn('part 2 on IA differs', self.out.getvalue())
        self.assertFalse(os.path.exists(state_path_for(self.path)))

    def test_resume_with_expired_upload_starts_over(self):
        s3 = FakeS3(upload_id='new')
        st = os.stat(self.path)
        save_state(self.path, dict(
            version=1, identifier='test-item', key='video.mp4', size=25000,
            mtime_ns=st.st_mtime_ns, part_size=10000, upload_id='gone'))
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            result = self.uploader().upload()
        self.assertEqual(result['upload_id'], 'new')
        self.assertEqual(sorted(s3.part_puts), [1, 2, 3])
        self.assertIn('no longer exists', self.out.getvalue())

    def test_resume_of_completed_upload_finishes(self):
        s3 = FakeS3()
        s3.complete_tasks.append({
            'task_id': 7, 'color': 'green',
            'args': {'complete_multipart_upload_id': 'done',
                     'complete_multipart_upload_filename': 'video.mp4'}})
        st = os.stat(self.path)
        save_state(self.path, dict(
            version=1, identifier='test-item', key='video.mp4', size=25000,
            mtime_ns=st.st_mtime_ns, part_size=10000, upload_id='done'))
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            result = self.uploader(delete=True).upload()
        self.assertTrue(result['skipped'])
        self.assertEqual(s3.part_puts, [])
        self.assertFalse(os.path.exists(self.path))
        self.assertFalse(os.path.exists(state_path_for(self.path)))
        self.assertIn('already completed on IA (task 7)', self.out.getvalue())

    def test_lost_complete_response_is_confirmed_by_task(self):
        s3 = FakeS3()
        state = {'lost': False}
        original = s3.handle

        def lose_first_complete(request, context):
            if (request.method == 'POST' and 'uploadid' in request.qs and
                    not state['lost']):
                state['lost'] = True
                original(request, context)   # IA completes it...
                context.status_code = 502    # ...but the answer is lost
                return 'bad gateway'
            return original(request, context)

        with requests_mock.Mocker() as m:
            m.register_uri(requests_mock.ANY, S3_URL,
                           text=lose_first_complete)
            m.get(TASKS_URL, json=s3.tasks)
            m.get(METADATA_URL, json={})
            result = self.uploader().upload()
        self.assertFalse(result['skipped'])
        self.assertEqual(s3.completed['video.mp4'], self.data)
        self.assertIn('complete OK', self.out.getvalue())

    def test_state_of_changed_file_is_ignored(self):
        s3 = FakeS3(upload_id='new')
        s3.uploads['old'] = {}
        save_state(self.path, dict(
            version=1, identifier='test-item', key='video.mp4', size=25000,
            mtime_ns=1, part_size=10000, upload_id='old'))
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            result = self.uploader().upload()
        self.assertEqual(result['upload_id'], 'new')

    def test_interrupted_upload_keeps_state(self):
        s3 = FakeS3()
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            m.put(S3_URL, status_code=403,
                  text='<Error><Code>AccessDenied</Code>'
                       '<Message>no</Message></Error>')
            with self.assertRaises(S3Error):
                self.uploader(parallel=1).upload()
        state = load_state(self.path)
        self.assertEqual(state['upload_id'], 'upload-1')
        self.assertEqual(state['part_size'], 10000)

    def test_retries_slowdown_and_server_errors(self):
        s3 = FakeS3()
        s3.slowdown_next = 2
        calls = {'n': 0}
        original = s3.handle

        def flaky(request, context):
            if request.method == 'PUT' and calls['n'] == 0:
                calls['n'] += 1
                context.status_code = 500
                return 'oops'
            return original(request, context)

        with requests_mock.Mocker() as m:
            m.register_uri(requests_mock.ANY, S3_URL, text=flaky)
            m.get(TASKS_URL, json=s3.tasks)
            m.get(METADATA_URL, json={})
            self.uploader(parallel=1).upload()
        self.assertEqual(s3.completed['video.mp4'], self.data)
        out = self.out.getvalue()
        self.assertIn('SlowDown', out)
        self.assertIn('retry 1/30', out)

    def test_slow_part_is_resent_then_sent_without_check(self):
        s3 = FakeS3()
        min_speeds = []

        class AlwaysSlow(PartReader):
            def read(self, size=-1):
                if self.min_speed:
                    raise LowSpeedError(1000, 60)
                return PartReader.read(self, size)

        def make_reader(*args, **kwargs):
            min_speeds.append(bool(kwargs['min_speed']))
            return AlwaysSlow(*args, **kwargs)

        with patch.object(multipart, 'PartReader', make_reader):
            with requests_mock.Mocker() as m:
                self.mock(m, s3)
                self.uploader(parallel=1, part_size=25000,
                              min_speed=1).upload()
        self.assertEqual(min_speeds, [True, True, True, False])
        self.assertEqual(s3.completed['video.mp4'], self.data)
        out = self.out.getvalue()
        self.assertIn('part 1 slow: 0.00 MiB/s for 60s (threshold 0.00 MiB/s),'
                      ' resending (retry 1/30)', out)
        self.assertIn('part 1 was slow 3 times in a row', out)

    def test_slow_start_reconnects_without_using_retries(self):
        s3 = FakeS3()
        rerolls = []

        class SlowStart(PartReader):
            def read(self, size=-1):
                if self.reroll_speed:
                    raise LowSpeedError(1000, 15, self.reroll_speed,
                                        reroll=True)
                return PartReader.read(self, size)

        def make_reader(*args, **kwargs):
            rerolls.append(bool(kwargs['reroll_speed']))
            return SlowStart(*args, **kwargs)

        with patch.object(multipart, 'PartReader', make_reader):
            with requests_mock.Mocker() as m:
                self.mock(m, s3)
                self.uploader(parallel=1, part_size=25000, retries=0,
                              rerolls=3).upload()
        self.assertEqual(rerolls, [True, True, True, False])
        self.assertEqual(s3.completed['video.mp4'], self.data)
        out = self.out.getvalue()
        self.assertIn('part 1 slow start: 0.00 MiB/s over 15s (want 1.50 '
                      'MiB/s), reconnecting (1/3)', out)
        self.assertIn('reconnecting (3/3); keeping the next connection', out)
        self.assertIn('retries 0 (0 slow), slow-start reconnects 3', out)

    def test_slow_ia_stops_reconnects_and_lowers_the_floor(self):
        s3 = FakeS3()
        calls = []

        class AllSlow(PartReader):
            def read(self, size=-1):
                if self.reroll_speed:
                    self.on_start(100 * 1024, False)
                    raise LowSpeedError(100 * 1024, 15, self.reroll_speed,
                                        reroll=True)
                return PartReader.read(self, size)

        def make_reader(*args, **kwargs):
            min_speed = kwargs['min_speed']
            calls.append((bool(kwargs['reroll_speed']),
                          min_speed()[0] if callable(min_speed)
                          else min_speed))
            return AllSlow(*args, **kwargs)

        with patch.object(multipart, 'PartReader', make_reader):
            with requests_mock.Mocker() as m:
                self.mock(m, s3)
                self.uploader(parallel=1, part_size=25000, retries=0,
                              rerolls=10, slow_ia_after=3,
                              min_speed=256 * 1024).upload()
        self.assertEqual(calls, [(True, 256 * 1024)] * 3 +
                                [(False, 50 * 1024)])
        self.assertEqual(s3.completed['video.mp4'], self.data)
        out = self.out.getvalue()
        self.assertIn('IA looks slow: the last 3 connections were all under '
                      '1.50 MiB/s (median 0.10 MiB/s); not reconnecting for '
                      '10m00s, minimum speed 0.05 MiB/s', out)
        self.assertIn('slow-start reconnects 3, IA slow periods 1', out)

    def test_waits_while_ia_is_over_its_limit(self):
        s3 = FakeS3()
        s3.over_limit = [1, 1]
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            uploader = self.uploader(parallel=1, part_size=25000)
            with patch.object(multipart, 'CHECK_LIMIT_CACHE', 0):
                uploader.upload()
        out = self.out.getvalue()
        self.assertEqual(out.count('IA over its task limit (check_limit), '
                                   'not sending yet'), 2)
        self.assertIn('initiate: IA over its task limit', out)
        self.assertEqual(s3.completed['video.mp4'], self.data)
        self.assertEqual(uploader.progress.limit_waits, 2)
        self.assertIn('IA busy (over-limit waits x2)',
                      uploader.progress.status_line())

    def test_sends_anyway_after_check_limit_max_wait(self):
        s3 = FakeS3()
        s3.over_limit = [1] * 100
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            with patch.object(multipart, 'CHECK_LIMIT_CACHE', 0):
                self.uploader(parallel=1, part_size=25000,
                              check_limit_max_wait=60,
                              slowdown_budget=10 ** 6).upload()
        self.assertIn('IA still over its task limit after', self.out.getvalue())
        self.assertEqual(s3.completed['video.mp4'], self.data)

    def test_slowdown_budget_ends_the_upload(self):
        s3 = FakeS3()
        s3.slowdown_next = 1000
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            with self.assertRaises(MultipartError) as cm:
                self.uploader(parallel=1, check_limit=False,
                              slowdown_budget=600).upload()
        self.assertIn('initiate: IA-S3 stayed busy for', str(cm.exception))
        out = self.out.getvalue()
        self.assertIn('initiate: IA busy (503 SlowDown: Please reduce your '
                      'request rate.); waiting', out)

    def test_slowdown_on_part_logs_bytes_sent(self):
        s3 = FakeS3()
        original = s3.handle
        state = {'done': False}

        def slow_down_first_part(request, context):
            if request.method == 'PUT' and not state['done']:
                state['done'] = True
                request.body.read()
                return s3._error(context, 503, 'SlowDown', 'Busy.')
            return original(request, context)

        with requests_mock.Mocker() as m:
            m.register_uri(requests_mock.ANY, S3_URL,
                           text=slow_down_first_part)
            m.get(TASKS_URL, json=s3.tasks)
            m.get(METADATA_URL, json={})
            uploader = self.uploader(parallel=1, part_size=25000)
            uploader.upload()
        self.assertIn('part 1: IA busy (503 SlowDown: Busy.) after sending '
                      '24.4 KiB of 24.4 KiB; waiting', self.out.getvalue())
        self.assertIn('IA busy (503 SlowDown x1)',
                      uploader.progress.status_line())

    def test_gives_up_after_retries(self):
        s3 = FakeS3()
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            m.put(S3_URL, status_code=500, text='oops')
            with self.assertRaises(MultipartError) as cm:
                self.uploader(parallel=1, retries=2).upload()
        self.assertIn('failed after 3 attempts', str(cm.exception))

    def test_complete_error_document(self):
        s3 = FakeS3()
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            m.post(S3_URL, [
                {'text': '<InitiateMultipartUploadResult><UploadId>upload-1'
                         '</UploadId></InitiateMultipartUploadResult>'},
                {'status_code': 200,
                 'text': '<Error><Code>InvalidPart</Code><Message>bad'
                         '</Message></Error>'},
            ])
            s3.uploads['upload-1'] = {}
            with self.assertRaises(S3Error) as cm:
                self.uploader().upload()
        self.assertEqual(cm.exception.code, 'InvalidPart')
        self.assertIn('complete FAILED', self.out.getvalue())
        self.assertFalse(os.path.exists(state_path_for(self.path)))

    def test_skips_file_already_on_ia(self):
        s3 = FakeS3()
        files = [{'name': 'video.mp4', 'size': '25000',
                  'md5': hashlib.md5(self.data).hexdigest()}]
        with requests_mock.Mocker() as m:
            self.mock(m, s3, files)
            result = self.uploader(delete=True).upload()
        self.assertTrue(result['skipped'])
        self.assertEqual(s3.requests, [])
        self.assertFalse(os.path.exists(self.path))

    def test_cli(self):
        s3 = FakeS3()
        config = os.path.join(self.tmp, 'ia.ini')
        with open(config, 'w') as f:
            f.write('[s3]\naccess = access\nsecret = secret\n')
        with requests_mock.Mocker() as m:
            self.mock(m, s3)
            code = multipart.main([
                'test-item', self.path, '--config', config,
                '--part-size', '10000', '--metadata', 'subject:a',
                '--metadata', 'subject:b', '--metadata', 'title:x', '-q'])
        self.assertEqual(code, 0)
        self.assertEqual(s3.completed['video.mp4'], self.data)
        headers = s3.requests[0][2]
        self.assertEqual(headers['x-archive-meta00-subject'], 'a')
        self.assertEqual(headers['x-archive-meta01-subject'], 'b')
        self.assertTrue(os.path.exists(self.path))

    def test_cli_parallel_from_env_and_flag(self):
        seen = []

        class Recorder(MultipartUploader):
            def upload(self):
                seen.append((self.parallel, self.part_size))
                return {'identifier': self.identifier}

        config = os.path.join(self.tmp, 'ia.ini')
        with open(config, 'w') as f:
            f.write('[s3]\naccess = access\nsecret = secret\n')
        env = {'TUBEUP_MULTIPART_PARALLEL': '2',
               'TUBEUP_MULTIPART_PART_SIZE': '64M'}
        with patch.object(multipart, 'MultipartUploader', Recorder), \
                patch.dict(os.environ, env), \
                patch('sys.stdout', io.StringIO()):
            multipart.main(['test-item', self.path, '--config', config])
            multipart.main(['test-item', self.path, '--config', config,
                            '--parallel', '6'])
        self.assertEqual(seen, [(2, 64 * MiB), (6, 64 * MiB)])

    def test_cli_failure_exit_code(self):
        config = os.path.join(self.tmp, 'ia.ini')
        with open(config, 'w') as f:
            f.write('[s3]\naccess = access\nsecret = secret\n')
        with requests_mock.Mocker() as m:
            m.get(METADATA_URL, json={})
            m.register_uri(requests_mock.ANY, S3_URL, status_code=403,
                           text='<Error><Code>AccessDenied</Code></Error>')
            with patch('sys.stderr', io.StringIO()):
                code = multipart.main(['test-item', self.path, '--config',
                                       config, '-q'])
        self.assertEqual(code, 1)


class TubeUpMultipartTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        patcher = patch.object(multipart, 'MIN_PART_SIZE', 1)
        patcher.start()
        self.addCleanup(patcher.stop)
        src = os.path.join(current_path, 'test_tubeup_files',
                           'Mountain_3_-_Video_Background_HD_1080p-6iRV8liah8A'
                           '.info.json')
        self.basename = os.path.join(self.tmp, 'downloads', 'vid')
        os.makedirs(os.path.dirname(self.basename))
        shutil.copy(src, self.basename + '.info.json')
        self.video = os.urandom(300000)
        with open(self.basename + '.mp4', 'wb') as f:
            f.write(self.video)

    def test_upload_ia_multipart(self):
        config = MultipartConfig(enabled=True, threshold=100000,
                                 part_size=100000, parallel=2,
                                 progress_interval=0)
        tu = TubeUp(dir_path=self.tmp, multipart=config,
                    ia_config_path=os.path.join(
                        current_path, 'test_tubeup_files',
                        'ia_config_for_test.ini'))
        s3 = FakeS3()
        order = []
        with requests_mock.Mocker() as m:
            m.get('https://s3.us.archive.org', json={'over_limit': 0})
            m.get('https://archive.org/metadata/test-item',
                  json={})
            m.get('https://archive.org/metadata/test-item/files', json={})
            m.get(TASKS_URL, json=s3.tasks)

            def small_put(request, context):
                order.append(('small', request.path))
                return ''
            m.put('https://s3.us.archive.org/test-item/vid.info.json',
                  text=small_put)

            def multipart_handler(request, context):
                order.append(('multipart', request.method))
                return s3.handle(request, context)
            m.register_uri(requests_mock.ANY,
                           re.compile(r'^https://s3\.us\.archive\.org/'
                                      r'test-item/vid\.mp4'),
                           text=multipart_handler)
            with patch('sys.stdout', io.StringIO()):
                identifier, meta = tu.upload_ia(
                    self.basename, custom_meta={'collection':
                                                'test_collection'},
                    custom_identifier='test-item')
        self.assertEqual(identifier, 'test-item')
        self.assertEqual(s3.completed['vid.mp4'], self.video)
        self.assertEqual(order[0][0], 'small')
        self.assertEqual(sorted(s3.part_puts), [1, 2, 3])
        initiate_headers = s3.requests[0][2]
        self.assertEqual(initiate_headers['x-archive-meta00-collection'],
                         'test_collection')
        # Both files are deleted after the upload, as before.
        self.assertEqual(os.listdir(os.path.dirname(self.basename)), [])

    def test_upload_ia_default_does_not_use_multipart(self):
        tu = TubeUp(dir_path=self.tmp,
                    ia_config_path=os.path.join(
                        current_path, 'test_tubeup_files',
                        'ia_config_for_test.ini'))
        with patch('tubeup.TubeUp.MultipartUploader') as uploader, \
                patch('internetarchive.item.Item.upload') as upload:
            with requests_mock.Mocker() as m:
                m.get('https://archive.org/metadata/vid-x', json={})
                m.get(re.compile('https://archive.org/metadata/'), json={})
                tu.upload_ia(self.basename)
        uploader.assert_not_called()
        files = sorted(os.path.basename(f) for f in upload.call_args[0][0])
        self.assertEqual(files, ['vid.info.json', 'vid.mp4'])
        self.assertEqual(json.loads(json.dumps(
            upload.call_args[1]['retries'])), 9001)
