"""Stdlib/in-memory design fixtures. No socket, Docker, host I/O or worker."""
import io
import http.client
import json
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_supervision import (BODY_CAP, INSPECTION_RESERVE,
    InspectionBudget, WireBoundedSocket, controller_accounting, handoff_state, inspect_read_only, read_plan)

CID = 'a'*64


class Response:
    def __init__(self, raw=None, headers=None, status=200):
        self.raw = json.dumps(dict(Id=CID)).encode() if raw is None else raw
        self.headers = [('Content-Type', 'application/json'), ('Content-Length', str(len(self.raw)))] \
            if headers is None else headers
        self.status = status
        self.closed = False
        self.stream = io.BytesIO(self.raw)

    def getheaders(self): return self.headers
    def read(self, count): return self.stream.read(count)
    def close(self): self.closed = True


class Connection:
    def __init__(self, response):
        self.response = response
        self.requests = []
        self.closed = False
        self.sock = WireBoundedSocket(MemorySocket(b''))

    def request(self, method, path, **kwargs): self.requests.append((method, path, kwargs))
    def getresponse(self): return self.response
    def close(self): self.closed = True


class MemorySocket:
    def __init__(self, raw):
        self.stream = io.BytesIO(raw)
        self.sent = []
        self.closed = False

    def recv(self, count): return self.stream.read(count)
    def sendall(self, raw): self.sent.append(raw)
    def close(self): self.closed = True


def inspect(response=None, *, cid=CID, budget=None):
    connection = Connection(Response() if response is None else response)
    result = inspect_read_only(connection, container_id=cid,
        budget=InspectionBudget(INSPECTION_RESERVE) if budget is None else budget)
    return result, connection


class SupervisionTests(unittest.TestCase):
    def completion(self):
        return dict(controller=dict(process_tree_cpu_seconds=56.633722,
            process_io=dict(rchar=538036277)), cpu_seconds_charged=10843.050663,
            read_bytes_charged=223616157541, within_caps=True, container_ids=[CID])

    def test_actual_overshoot_added_despite_original_within_caps(self):
        original = self.completion()
        before = json.dumps(original, sort_keys=True)
        result = controller_accounting(original)
        self.assertEqual(result['controller_read_overshoot_bytes'], 1165365)
        self.assertEqual(result['read_bytes_charged_at_least'], 223617322906)
        self.assertEqual(result['cpu_seconds_charged_at_least'], 10843.050663)
        self.assertFalse(result['controller_within_reserved_caps'])
        self.assertTrue(result['original_total_within_caps_claim'])
        self.assertFalse(result['accounting_settled_for_resume'])
        self.assertEqual(json.dumps(original, sort_keys=True), before)

    def test_reservation_not_refunded_when_actual_less(self):
        original = self.completion()
        original['controller']['process_io']['rchar'] = 1234
        result = controller_accounting(original)
        self.assertEqual(result['read_bytes_charged_at_least'], original['read_bytes_charged'])
        original['controller']['process_tree_cpu_seconds'] = 700
        self.assertEqual(controller_accounting(original)['cpu_seconds_charged_at_least'],
            original['cpu_seconds_charged']+100)

    def test_invalid_or_nonfinite_counters_stop(self):
        for invalid in (-1, True, 1.0):
            original = self.completion()
            original['controller']['process_io']['rchar'] = invalid
            with self.assertRaises(QualificationError): controller_accounting(original)
        for invalid in (float('nan'), float('inf'), -1, True):
            original = self.completion()
            original['cpu_seconds_charged'] = invalid
            with self.assertRaises(QualificationError): controller_accounting(original)

    def test_legacy_subprocess_design_cannot_cover_36h_cap(self):
        plan = read_plan(window_seconds=36*3600, setup_bytes=4*1024**2,
            finalization_bytes=8*1024**2, probes=[
                dict(name='inspect', period_seconds=10, read_bytes_per_call=213897),
                dict(name='volume_guard', period_seconds=30, read_bytes_per_call=1427622)])
        self.assertEqual(plan['status'], 'STOP_CONTROLLER_READ_PLAN_EXCEEDS_CAP')
        self.assertGreater(plan['read_bytes_upper_bound'], 8*1024**3)
        self.assertFalse(plan['quota_changed'])

    def test_bounded_candidate_fits_arithmetic_not_runtime_or_guard_proof(self):
        plan = read_plan(window_seconds=36*3600, setup_bytes=4*1024**2,
            finalization_bytes=32*1024**2, probes=[
                dict(name='resident_inspect', period_seconds=60, read_bytes_per_call=INSPECTION_RESERVE),
                dict(name='light_guards_and_meter', period_seconds=10, read_bytes_per_call=20*1024)])
        self.assertEqual(plan['status'], 'READ_ARITHMETIC_FITS_NOT_RUNTIME_PROOF')
        self.assertFalse(plan['execution_approved'])
        self.assertFalse(plan['guard_equivalence_verified'])
        self.assertFalse(plan['actual_transport_verified'])

    def test_plan_includes_first_endpoint_and_rejects_zero_unbounded_or_duplicate(self):
        probe = dict(name='meter', period_seconds=10, read_bytes_per_call=1)
        plan = read_plan(window_seconds=10, setup_bytes=0, finalization_bytes=1, probes=[probe])
        self.assertEqual(plan['probes'][0]['calls'], 2)
        for probes in ([], [probe, probe], [dict(probe, read_bytes_per_call=0)],
                       [dict(probe, period_seconds=True)], [dict(probe, name='../bad')]):
            with self.assertRaises(QualificationError):
                read_plan(window_seconds=10, setup_bytes=0, finalization_bytes=1, probes=probes)

    def test_only_exact_get_connection_can_be_reused_with_no_subprocess(self):
        budget = InspectionBudget(2*INSPECTION_RESERVE)
        result, connection = inspect(budget=budget)
        connection.response = Response()
        again = inspect_read_only(connection, container_id=CID, budget=budget)
        self.assertEqual(result, again)
        self.assertEqual(budget.calls, 2)
        self.assertEqual(budget.reserved, 2*INSPECTION_RESERVE)
        self.assertFalse(connection.closed)
        self.assertTrue(connection.response.closed)
        self.assertTrue(all(method == 'GET' and path == '/containers/'+CID+'/json'
            for method, path, _ in connection.requests))
        with self.assertRaises(QualificationError):
            inspect_read_only(connection, container_id=CID, budget=budget)
        self.assertEqual(len(connection.requests), 2)

    def test_id_injection_rejected_before_request_or_debit(self):
        for cid in ('a'*12, CID.upper(), CID+'/start', '../json', '', None):
            budget = InspectionBudget(INSPECTION_RESERVE)
            connection = Connection(Response())
            with self.assertRaises(QualificationError):
                inspect_read_only(connection, container_id=cid, budget=budget)
            self.assertEqual(connection.requests, [])
            self.assertEqual(budget.reserved, 0)

    def test_http_errors_encoded_oversize_duplicate_or_wrong_id_stop(self):
        responses = [Response(status=404), Response(raw=b'x'*(BODY_CAP+1)),
            Response(raw=b'{"Id":"'+CID.encode()+b'","Id":"other"}'),
            Response(raw=b'{"Id":"'+CID.encode()+b'","x":NaN}'),
            Response(raw=json.dumps(dict(Id='b'*64)).encode()),
            Response(headers=[('Content-Type', 'application/json'), ('Content-Encoding', 'gzip')]),
            Response(headers=[('Content-Type', 'application/json'), ('Content-Length', '1'),
                ('content-length', '1')]),
            Response(headers=[('Content-Type', 'application/json'), ('Content-Length', '1'),
                ('Transfer-Encoding', 'chunked')]),
            Response(headers=[('Content-Type', 'application/json'), ('Content-Length', '1')]),
            Response(headers=[('Huge', 'x'*8192)]),
            Response(headers=[('Content-Type', 'application/json')])]
        for response in responses:
            with self.subTest(headers=response.headers, status=response.status):
                budget = InspectionBudget(INSPECTION_RESERVE)
                connection = Connection(response)
                with self.assertRaises((QualificationError, ValueError)):
                    inspect_read_only(connection, container_id=CID, budget=budget)
                self.assertTrue(connection.closed)
                self.assertTrue(response.closed)
                self.assertEqual(budget.reserved, INSPECTION_RESERVE)

    def test_unsupported_or_unknown_framing_stops_before_body(self):
        for headers in ([('Content-Type', 'application/json'), ('Transfer-Encoding', 'gzip, chunked')],
                        [('Content-Type', 'application/json')]):
            response = Response(headers=headers)
            with self.assertRaises(QualificationError): inspect(response)
            self.assertEqual(response.stream.tell(), 0)

    def test_real_http_parser_chunked_in_memory_with_wire_accounting(self):
        body = json.dumps(dict(Id=CID)).encode()
        raw = (b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n'
            +format(len(body), 'x').encode()+b'\r\n'+body+b'\r\n0\r\n\r\n')
        socket = MemorySocket(raw)
        connection = http.client.HTTPConnection('fixture.invalid', timeout=1)
        connection.sock = WireBoundedSocket(socket)
        budget = InspectionBudget(2*INSPECTION_RESERVE)
        self.assertEqual(inspect_read_only(connection, container_id=CID, budget=budget)['Id'], CID)
        self.assertEqual(budget.observed_wire_bytes, len(raw))
        self.assertFalse(socket.closed)
        self.assertFalse(connection.sock.armed)
        socket.stream = io.BytesIO(raw)
        self.assertEqual(inspect_read_only(connection, container_id=CID, budget=budget)['Id'], CID)
        self.assertEqual(budget.observed_wire_bytes, 2*len(raw))
        self.assertTrue(all(request.startswith(b'GET /containers/'+CID.encode()+b'/json HTTP/1.1\r\n')
            for request in socket.sent))
        connection.close()

    def test_tiny_chunk_or_header_flood_cannot_exceed_wire_reservation(self):
        for raw in (b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n'
                    +b'1\r\nx\r\n'*20000+b'0\r\n\r\n',
                    b'HTTP/1.1 200 OK\r\nX-Huge: '+b'x'*100000+b'\r\n\r\n'):
            socket = MemorySocket(raw)
            connection = http.client.HTTPConnection('fixture.invalid', timeout=1)
            connection.sock = WireBoundedSocket(socket)
            budget = InspectionBudget(INSPECTION_RESERVE)
            with self.assertRaises((QualificationError, http.client.HTTPException)):
                inspect_read_only(connection, container_id=CID, budget=budget)
            self.assertLessEqual(budget.observed_wire_bytes, INSPECTION_RESERVE)
            self.assertEqual(budget.reserved, INSPECTION_RESERVE)
            self.assertTrue(socket.closed)

    def test_transport_error_closes_connection_and_never_refunds(self):
        connection = Connection(Response())
        def fail(*args, **kwargs): raise OSError('fixture-only')
        connection.request = fail
        budget = InspectionBudget(INSPECTION_RESERVE)
        with self.assertRaises(OSError):
            inspect_read_only(connection, container_id=CID, budget=budget)
        self.assertTrue(connection.closed)
        self.assertEqual(budget.reserved, INSPECTION_RESERVE)

    def test_no_implicit_socket_creation_dns_or_reconnect(self):
        connection = http.client.HTTPConnection('fixture.invalid', timeout=1)
        budget = InspectionBudget(INSPECTION_RESERVE)
        with self.assertRaises(QualificationError):
            inspect_read_only(connection, container_id=CID, budget=budget)
        self.assertEqual(budget.calls, 0)
        self.assertIsNone(connection.sock)

    def test_stopped_exit137_no_oom_cannot_be_adopted_or_restarted(self):
        value = handoff_state(actual=dict(Id=CID, RestartCount=0,
            State=dict(Running=False, ExitCode=137, OOMKilled=False)), completion=self.completion())
        self.assertEqual(value['status'], 'STOPPED_WORKER_NOT_ADOPTABLE')
        self.assertFalse(value['oom_killed'])
        self.assertFalse(value['worker_restart_authorized'])
        self.assertFalse(value['partial_database_accepted_as_checkpoint'])
        self.assertFalse(value['controller_replacement_authorized'])

    def test_live_status_is_not_replacement_authority_and_requires_exact_binding(self):
        actual = dict(Id=CID, RestartCount=0, State=dict(Running=True, ExitCode=0, OOMKilled=False))
        self.assertEqual(handoff_state(actual=actual, completion=self.completion())['status'],
            'LIVE_WORKER_REQUIRES_SEPARATE_ATTESTED_HANDOFF')
        actual['Id'] = 'b'*64
        with self.assertRaises(QualificationError): handoff_state(actual=actual, completion=self.completion())


if __name__ == '__main__': unittest.main()
