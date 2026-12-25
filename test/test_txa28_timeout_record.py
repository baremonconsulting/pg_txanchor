"""TXA-28, scenario O3: the record that classifies the cause of a protected-read timeout.
These tests need no server.  They check the shared phase vocabulary, every rule of the
classification, the record builder's refusal of unknown or sensitive content, and the
JSON Lines output."""

import importlib.util
import io
import json
import pathlib
import unittest
from datetime import datetime, timedelta, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "lab" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


record = load("timeout_record")

T0 = datetime(2026, 12, 24, 23, 0, 0, tzinfo=timezone.utc)
TARGET = 0x3000148
SYSTEM = 7400000000000000001


def at(ms):
    return T0 + timedelta(milliseconds=ms)


def writer(flush=TARGET + 0x100, *, walsender=None, unavailable=None, identity=True, ms=10,
           privileges="monitor", timeline=1):
    sample = dict(endpoint="writer", privileges=privileges, started_at=at(ms), ended_at=at(ms + 2),
                  identity=dict(system=SYSTEM, database=5, in_recovery=False) if identity else None,
                  flush_lsn=flush, timeline=timeline, walsender=walsender, unavailable=dict(unavailable or {}))
    if identity is not True and identity:
        sample["identity"] = identity
    return sample


def sender(sent=TARGET + 0x100, state="streaming"):
    return dict(state=state, sent_lsn=sent, write_lsn=sent, flush_lsn=sent, replay_lsn=None)


def standby(received=TARGET + 0x100, replay=TARGET + 0x100, *, receiver="streaming", pause="not paused",
            unavailable=None, identity=True, ms=20, privileges="monitor", written=None, flushed=None,
            timeline=None):
    sample = dict(endpoint="reader", privileges=privileges, started_at=at(ms), ended_at=at(ms + 2),
                  identity=dict(system=SYSTEM, database=5, in_recovery=True) if identity else None,
                  receive_lsn=received, written_lsn=written, flushed_lsn=flushed, receiver=receiver,
                  replay_lsn=replay, pause_state=pause, unavailable=dict(unavailable or {}))
    if timeline is not None:
        sample["timeline"] = timeline
    if identity is not True and identity:
        sample["identity"] = identity
    return sample


def context(**changes):
    base = dict(request="o3-r1-c3a-1", side="read", phase="wait", outcome="TIMEOUT", phase_result="timeout",
                started_at=at(-1000), ended_at=at(0),
                node=dict(endpoint="reader", system=SYSTEM, database=5, backend_pid=4242,
                          backend_start=at(-5000), in_recovery=True),
                authority_generation="0123456789abcdef",
                target=dict(kind="exact", lsn=TARGET, timeline=1,
                            token_sha256=record.fingerprint("TXA1:v2:exact:secret-token")),
                replay=dict(completed=dict(lsn=TARGET - 0x40, timeline=1),
                            started=dict(lsn=TARGET - 0x40, timeline=1)))
    base.update(changes)
    return base


class VocabularyTests(unittest.TestCase):
    def test_phases_are_the_trace_vocabulary_of_txa47(self):
        self.assertEqual(("arm", "write", "commit", "take"), record.WRITE_PHASES)
        self.assertEqual(("validate", "wait", "revalidate", "snapshot", "read", "post_check", "release"),
                         record.READ_PHASES)

    def test_schema_identity(self):
        self.assertEqual(("txa-lab-trace", 1, "timeout_cause"), (record.SCHEMA, record.VERSION, record.KIND))

    def test_lsn_text_round_trip(self):
        for value in (0, 1, 0x3000148, 0xFFFFFFFF, 0x1_00000000, 0xA_0000_0028):
            self.assertEqual(value, record.parse_lsn(record.lsn_text(value)))
        self.assertEqual("0/3000148", record.lsn_text(0x3000148))
        self.assertEqual("A/28", record.lsn_text(0xA_0000_0028))

    def test_fingerprint_is_a_short_digest(self):
        value = record.fingerprint("TXA1:v2:exact:secret-token")
        self.assertRegex(value, r"^[0-9a-f]{16}$")
        self.assertNotEqual(value, record.fingerprint("TXA1:v2:exact:secret-tokeN"))


class ClassificationTests(unittest.TestCase):
    def classify(self, w, s, node=None):
        return record.classify(TARGET, w, s, node or context()["node"])

    def assertClass(self, expected, basis, result):
        self.assertEqual(expected, result["class"], result)
        self.assertIn(basis, result["basis"], result)

    def test_writer_not_flushed(self):
        result = self.classify(writer(flush=TARGET - 1), standby(received=TARGET - 1, replay=TARGET - 1))
        self.assertClass("NOT_FLUSHED", "writer-not-flushed", result)
        self.assertEqual(at(12), result["at"])

    def test_flushed_but_walsender_behind(self):
        result = self.classify(writer(walsender=sender(sent=TARGET - 8)), standby(received=TARGET - 8,
                                                                                   replay=TARGET - 8))
        self.assertClass("NOT_SENT", "walsender-behind", result)

    def test_walsender_behind_decides_even_if_the_standby_caught_up_later(self):
        # The writer is sampled first; a later standby position does not move the bound.
        result = self.classify(writer(walsender=sender(sent=TARGET - 8)), standby())
        self.assertClass("NOT_SENT", "walsender-behind", result)

    def test_no_walsender_for_the_standby(self):
        result = self.classify(writer(unavailable=dict(walsender="absent")),
                               standby(received=TARGET - 8, replay=TARGET - 8, receiver="absent"))
        self.assertClass("NOT_SENT", "no-walsender", result)

    def test_no_wal_receiver_without_privileges(self):
        result = self.classify(writer(unavailable=dict(walsender="privilege"), privileges="basic"),
                               standby(received=TARGET - 8, replay=TARGET - 8, receiver="absent",
                                       privileges="basic"))
        self.assertClass("NOT_RECEIVED", "no-receiver", result)

    def test_no_wal_receiver_after_the_walsender_sent_the_target(self):
        # A walsender on a half-open connection can have sent the target while the standby
        # restarts its WAL receiver: the target was sent but not received.
        result = self.classify(writer(walsender=sender()),
                               standby(received=TARGET - 8, replay=TARGET - 8, receiver="absent"))
        self.assertClass("NOT_RECEIVED", "no-receiver", result)

    def test_sent_but_not_received(self):
        result = self.classify(writer(walsender=sender()), standby(received=TARGET - 8, replay=TARGET - 8))
        self.assertClass("NOT_RECEIVED", "receiver-behind-sent", result)

    def test_not_received_with_sent_position_unknown(self):
        result = self.classify(writer(unavailable=dict(walsender="privilege"), privileges="basic"),
                               standby(received=TARGET - 8, replay=TARGET - 8, privileges="basic",
                                       receiver="present"))
        self.assertClass("NOT_RECEIVED", "sent-unknown", result)

    def test_received_not_replayed(self):
        result = self.classify(writer(walsender=sender()), standby(replay=TARGET - 8, pause="paused"))
        self.assertClass("NOT_REPLAYED", "replay-behind", result)
        self.assertIn("replay-paused", result["basis"])
        self.assertEqual(at(22), result["at"])

    def test_replay_covers_the_target(self):
        result = self.classify(writer(walsender=sender()), standby())
        self.assertClass("REPLAYED", "replay-covers", result)

    def test_absent_walsender_after_the_target_arrived(self):
        result = self.classify(writer(unavailable=dict(walsender="absent")),
                               standby(replay=TARGET - 8, receiver="absent"))
        self.assertClass("NOT_REPLAYED", "replay-behind", result)

    def test_replay_beyond_the_streamed_position_covers_the_target(self):
        # WAL restored from an archive is replayed without being received by streaming.
        result = self.classify(writer(walsender=sender()), standby(received=TARGET - 8, replay=TARGET + 8))
        self.assertClass("REPLAYED", "replay-covers", result)

    def test_no_receiver_and_no_streamed_position(self):
        hidden = dict(state=None, sent_lsn=None, write_lsn=None, flush_lsn=None, replay_lsn=None)
        result = self.classify(writer(walsender=hidden, unavailable=dict(walsender="privilege"), privileges="basic"),
                               standby(received=None, replay=TARGET - 8, receiver="absent", privileges="basic"))
        self.assertClass("NOT_RECEIVED", "no-receiver", result)

    def test_failed_writer_connection(self):
        failed = writer(flush=None, identity=False, unavailable=dict(identity="connect-failed"))
        failed["privileges"] = None
        self.assertClass("INCOMPLETE", "writer-unknown", self.classify(failed, standby()))
        rec = record.build_record(context(), failed, standby())
        self.assertEqual("connect-failed", rec["samples"][0]["unavailable"]["identity"])
        self.assertEqual([], record.validate_record(rec))

    def test_missing_writer_sample_is_incomplete(self):
        self.assertClass("INCOMPLETE", "writer-unknown", self.classify(None, standby()))
        self.assertClass("INCOMPLETE", "writer-unknown",
                         self.classify(writer(flush=None, unavailable=dict(flush_lsn="connect-failed")), standby()))
        self.assertClass("INCOMPLETE", "writer-unknown", self.classify(writer(identity=False), standby()))

    def test_missing_standby_positions_are_incomplete(self):
        self.assertClass("INCOMPLETE", "standby-unknown", self.classify(writer(), None))
        self.assertClass("INCOMPLETE", "standby-unknown", self.classify(writer(), standby(identity=False)))
        self.assertClass("INCOMPLETE", "received-unknown",
                         self.classify(writer(), standby(received=None, replay=TARGET - 8)))
        self.assertClass("INCOMPLETE", "replay-unknown",
                         self.classify(writer(), standby(replay=None)))

    def test_identity_contradictions(self):
        promoted = dict(system=SYSTEM, database=5, in_recovery=True)
        self.assertClass("INCONSISTENT", "writer-role", self.classify(writer(identity=promoted), standby()))
        other = dict(system=SYSTEM + 1, database=5, in_recovery=False)
        self.assertClass("INCONSISTENT", "writer-system", self.classify(writer(identity=other), standby()))
        writer_like = dict(system=SYSTEM, database=5, in_recovery=False)
        self.assertClass("INCONSISTENT", "standby-role",
                         self.classify(writer(), standby(identity=writer_like)))
        stranger = dict(system=SYSTEM, database=6, in_recovery=True)
        self.assertClass("INCONSISTENT", "standby-system",
                         self.classify(writer(), standby(identity=stranger)))

    def test_standby_sample_from_another_endpoint(self):
        other = standby()
        other["endpoint"] = "reader-2"
        self.assertClass("INCONSISTENT", "standby-endpoint", self.classify(writer(), other))

    def test_a_writer_on_another_timeline_cannot_be_compared(self):
        node = context()["node"]
        result = record.classify(TARGET, writer(flush=TARGET - 8, timeline=2), standby(), node, timeline=1)
        self.assertClass("INCONSISTENT", "timeline", result)
        self.assertEqual(at(12), result["at"])

    def test_a_standby_on_another_timeline_cannot_be_compared(self):
        node = context()["node"]
        result = record.classify(TARGET, writer(walsender=sender()), standby(timeline=2), node, timeline=1)
        self.assertClass("INCONSISTENT", "timeline", result)
        self.assertEqual(at(22), result["at"])

    def test_timelines_are_compared_only_when_known(self):
        node = context()["node"]
        same = record.classify(TARGET, writer(walsender=sender()), standby(replay=TARGET - 8, timeline=1), node,
                               timeline=1)
        self.assertClass("NOT_REPLAYED", "replay-behind", same)
        numeric = record.classify(TARGET, writer(flush=TARGET - 8, timeline=2), standby(timeline=2), node,
                                  timeline=None)
        self.assertClass("NOT_FLUSHED", "writer-not-flushed", numeric)
        unknown = record.classify(TARGET, writer(walsender=sender(), timeline=None), standby(), node, timeline=1)
        self.assertClass("REPLAYED", "replay-covers", unknown)

    def test_ambiguous_walsender_is_not_used(self):
        result = self.classify(writer(unavailable=dict(walsender="ambiguous")),
                               standby(received=TARGET - 8, replay=TARGET - 8))
        self.assertClass("NOT_RECEIVED", "sent-unknown", result)


class RecordTests(unittest.TestCase):
    def test_record_fields(self):
        rec = record.build_record(context(), writer(walsender=sender()), standby(replay=TARGET - 8))
        self.assertEqual(("txa-lab-trace", 1, "timeout_cause"), (rec["schema"], rec["version"], rec["kind"]))
        self.assertEqual(("read", "wait", "TIMEOUT", "timeout"),
                         (rec["side"], rec["phase"], rec["outcome"], rec["phase_result"]))
        self.assertEqual("0/3000148", rec["target"]["lsn"])
        self.assertEqual("2026-12-24T23:00:00.000000Z", rec["ended_at"])
        self.assertEqual("NOT_REPLAYED", rec["classification"]["class"])
        self.assertTrue(rec["non_atomic"])
        self.assertEqual(["writer", "standby"], [sample["node"] for sample in rec["samples"]])
        self.assertEqual("0/3000140", rec["samples"][1]["replay_lsn"])
        self.assertEqual("0/3000108", rec["replay"]["completed"]["lsn"])
        self.assertEqual([], record.validate_record(rec))
        json.dumps(rec)

    def test_record_never_carries_the_token(self):
        rec = record.build_record(context(), writer(), standby())
        text = json.dumps(rec)
        self.assertNotIn("secret-token", text)
        self.assertEqual([], record.scan_forbidden(rec, ["TXA1:v2:exact:secret-token", "secret-token"]))

    def test_scan_forbidden_finds_leaked_values(self):
        rec = record.build_record(context(), writer(), standby())
        rec["samples"][0]["leak"] = "reader.txa4.invalid"
        self.assertEqual(["reader.txa4.invalid"], record.scan_forbidden(rec, ["reader.txa4.invalid", "192.0.2.9"]))

    def test_builder_refuses_free_text_and_unknown_values(self):
        cases = [
            dict(request="has space"), dict(request=""), dict(phase="commit"), dict(phase="sleep"),
            dict(phase="read"), dict(outcome="CANCELLED"),
            dict(side="write"), dict(outcome="SATISFIED"), dict(phase_result="SELECT secret"),
            dict(authority_generation="not-hex"),
            dict(target=dict(kind="exact", lsn=TARGET, timeline=1, token_sha256="TXA1:v2:exact:x")),
            dict(target=dict(kind="watermark", lsn=TARGET, timeline=1, token_sha256=None)),
            dict(node=dict(endpoint="bad label!", system=SYSTEM, database=5, backend_pid=1,
                           backend_start=at(0), in_recovery=True)),
            dict(started_at=datetime(2026, 12, 24, 23, 0, 0)),
        ]
        for change in cases:
            with self.subTest(change=change), self.assertRaises(ValueError):
                record.build_record(context(**change), writer(), standby())

    def test_builder_refuses_unknown_sample_content(self):
        bad_writer = writer()
        bad_writer["query"] = "SELECT * FROM accounts"
        with self.assertRaises(ValueError):
            record.build_record(context(), bad_writer, standby())
        bad_standby = standby(receiver="streaming; DROP")
        with self.assertRaises(ValueError):
            record.build_record(context(), writer(), bad_standby)
        bad_reason = writer(unavailable=dict(flush_lsn="free text from a server"))
        with self.assertRaises(ValueError):
            record.build_record(context(), bad_reason, standby())

    def test_every_wal_receiver_state_of_postgresql_19_is_accepted(self):
        # The states of pg_stat_wal_receiver.status in REL_19_0; the server shows a
        # receiver that has connected but not yet streamed as "connecting".
        for state in ("stopped", "starting", "connecting", "streaming", "waiting", "restarting", "stopping"):
            with self.subTest(state=state):
                rec = record.build_record(context(), writer(walsender=sender()), standby(receiver=state))
                self.assertEqual(state, rec["samples"][1]["receiver"])
                self.assertEqual([], record.validate_record(rec))

    def test_sqlstate_reason_is_allowed(self):
        rec = record.build_record(context(), writer(flush=None, unavailable=dict(flush_lsn="error:57014")),
                                  standby())
        self.assertEqual("error:57014", rec["samples"][0]["unavailable"]["flush_lsn"])
        self.assertEqual("INCOMPLETE", rec["classification"]["class"])

    def test_numeric_target_without_token(self):
        rec = record.build_record(context(target=dict(kind="lsn", lsn=TARGET, timeline=None, token_sha256=None),
                                          replay=None),
                                  writer(flush=TARGET - 1), standby(received=TARGET - 1, replay=TARGET - 1))
        self.assertEqual("lsn", rec["target"]["kind"])
        self.assertIsNone(rec["replay"])
        self.assertEqual("NOT_FLUSHED", rec["classification"]["class"])
        self.assertEqual([], record.validate_record(rec))

    def test_validate_record_rechecks_the_class(self):
        rec = record.build_record(context(), writer(walsender=sender()), standby(replay=TARGET - 8))
        rec["classification"]["class"] = "REPLAYED"
        self.assertIn("classification differs from the recomputed class NOT_REPLAYED", record.validate_record(rec))
        rec = record.build_record(context(), writer(), standby())
        del rec["authority_generation"]
        self.assertIn("missing field authority_generation", record.validate_record(rec))
        rec = record.build_record(context(), writer(), standby())
        rec["version"] = 2
        self.assertIn("unknown schema or version", record.validate_record(rec))

    def test_the_record_compares_the_standby_timeline_with_the_target(self):
        rec = record.build_record(context(), writer(walsender=sender()), standby(timeline=2))
        self.assertEqual(2, rec["samples"][1]["timeline"])
        self.assertEqual(dict(cls="INCONSISTENT", basis=["timeline"]),
                         dict(cls=rec["classification"]["class"], basis=rec["classification"]["basis"]))
        self.assertEqual([], record.validate_record(rec))
        rec = record.build_record(context(), writer(walsender=sender()), standby(timeline=1))
        self.assertEqual("REPLAYED", rec["classification"]["class"])

    def test_classification_from_a_serialised_record(self):
        rec = record.build_record(context(), writer(walsender=sender(sent=TARGET - 8)), standby())
        again = record.reclassify(json.loads(json.dumps(rec)))
        self.assertEqual(rec["classification"], again)


class SinkTests(unittest.TestCase):
    def test_json_lines(self):
        stream = io.StringIO()
        sink = record.JsonLinesSink(stream)
        first = record.build_record(context(), writer(), standby())
        second = record.build_record(context(request="o3-r1-c3a-2"), writer(), standby())
        sink.write(first)
        sink.write(second)
        lines = stream.getvalue().splitlines()
        self.assertEqual(2, len(lines))
        self.assertEqual(first, json.loads(lines[0]))
        self.assertEqual("o3-r1-c3a-2", json.loads(lines[1])["request"])

    def test_memory_sink(self):
        sink = record.MemorySink()
        sink.write(record.build_record(context(), writer(), standby()))
        self.assertEqual(1, len(sink.records))


if __name__ == "__main__":
    unittest.main()
