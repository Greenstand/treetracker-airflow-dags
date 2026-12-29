"""Tests for lib/session_time_chopping.py.

Requires a Postgres/PostGIS database with the field_data schema (field-data
migrations applied, including field_data_job_log). Set:

    SESSION_CHOP_TEST_DATABASE_URL=postgresql://user:pass@host:5432/dbname

Tests create their own device_configuration / wallet_registration / session /
raw_capture rows and clean them up afterwards. They are skipped when the env
var is not set.
"""

import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone

try:  # running from repo root (pytest) or from lib/ (unittest discover)
    from lib import session_time_chopping as stc
except ImportError:  # pragma: no cover
    import session_time_chopping as stc

DB_URL = os.environ.get("SESSION_CHOP_TEST_DATABASE_URL")

UTC = timezone.utc


@unittest.skipUnless(DB_URL, "SESSION_CHOP_TEST_DATABASE_URL not set")
class SessionTimeChoppingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg2
        import psycopg2.extras

        cls.psycopg2 = psycopg2
        cls.extras = psycopg2.extras
        cls.conn = psycopg2.connect(DB_URL)
        cls.device_id = uuid.uuid4()
        cls.wallet_id = uuid.uuid4()
        with cls.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO field_data.device_configuration
                    (id, device_identifier, brand, model, device, serial, hardware,
                     manufacturer, app_build, app_version, os_version, sdk_version, logged_at)
                VALUES (%s, 'test-device', 'test', 'test', 'test', 'test', 'test',
                        'test', 'test', 'test', 'test', 'test', now())
                """,
                (cls.device_id,),
            )
            cur.execute(
                """
                INSERT INTO field_data.wallet_registration
                    (id, wallet, user_photo_url, grower_account_id, first_name, last_name,
                     lat, lon, registered_at)
                VALUES (%s, 'test-wallet', 'http://example.invalid/photo.png', %s,
                        'Test', 'Grower', 0, 0, now())
                """,
                (cls.wallet_id, uuid.uuid4()),
            )
        cls.conn.commit()

    @classmethod
    def tearDownClass(cls):
        with cls.conn.cursor() as cur:
            cur.execute("DELETE FROM field_data.device_configuration WHERE id = %s", (cls.device_id,))
            cur.execute("DELETE FROM field_data.wallet_registration WHERE id = %s", (cls.wallet_id,))
        cls.conn.commit()
        cls.conn.close()

    def setUp(self):
        self.session_ids = []
        self.run_ids = []

    def tearDown(self):
        conn = self.conn
        with conn.cursor() as cur:
            if self.session_ids:
                cur.execute(
                    "DELETE FROM field_data.raw_capture WHERE session_id = ANY(%s::uuid[])",
                    (self.session_ids,),
                )
                cur.execute(
                    "DELETE FROM field_data.session_segment WHERE session_id = ANY(%s::uuid[])",
                    (self.session_ids,),
                )
                cur.execute(
                    "DELETE FROM field_data.session WHERE id = ANY(%s::uuid[])",
                    (self.session_ids,),
                )
            if self.run_ids:
                cur.execute(
                    "DELETE FROM field_data.field_data_job_log WHERE job_details->>'run_id' = ANY(%s::text[])",
                    (self.run_ids,),
                )
        conn.commit()

    # ---- helpers ---------------------------------------------------------
    def _run_id(self, prefix="test"):
        rid = f"{prefix}-{uuid.uuid4()}"
        self.run_ids.append(rid)
        return rid

    def _new_session(self, created_at=None, processed_at=None, start_time=None):
        session_id = uuid.uuid4()
        if created_at is None:
            created_at = datetime.now(UTC) - timedelta(hours=48)
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO field_data.session
                    (id, device_configuration_id, originating_wallet_registration_id,
                     created_at, processed_at, start_time)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (session_id, self.device_id, self.wallet_id, created_at, processed_at, start_time),
            )
        self.session_ids.append(session_id)
        self.conn.commit()
        return session_id

    def _add_capture(self, session_id, captured_at, lat, lon, **extra):
        capture_id = uuid.uuid4()
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO field_data.raw_capture
                    (id, reference_id, image_url, lat, lon, status, created_at, updated_at,
                     captured_at, session_id)
                VALUES (%s, %s, 'http://example.invalid/capture.jpg', %s, %s, 'unprocessed',
                        now(), now(), %s, %s)
                """,
                (capture_id, int(uuid.uuid4().int % 1000000000), lat, lon, captured_at, session_id),
            )
            for column, value in extra.items():
                cur.execute(
                    "UPDATE field_data.raw_capture SET %s = %%s WHERE id = %%s" % column,
                    (value, capture_id),
                )
        self.conn.commit()
        return capture_id

    def _query(self, sql, params=None):
        with self.conn.cursor(cursor_factory=self.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return cur.fetchall()

    def _segments(self, session_id):
        return self._query(
            """
            SELECT id, starts_at, ends_at, GeometryType(convex_hull) AS geom_type,
                   ST_IsValid(convex_hull) AS valid, ST_IsEmpty(convex_hull) AS empty,
                   ST_Area(convex_hull) AS area
            FROM field_data.session_segment
            WHERE session_id = %s
            ORDER BY starts_at ASC
            """,
            (session_id,),
        )

    def _capture_groups(self, session_id):
        rows = self._query(
            """
            SELECT id, captured_at, session_segment_id
            FROM field_data.raw_capture WHERE session_id = %s ORDER BY captured_at ASC, id ASC
            """,
            (session_id,),
        )
        groups = []
        for row in rows:
            if not groups or groups[-1][0] != row["session_segment_id"]:
                groups.append((row["session_segment_id"], []))
            groups[-1][1].append(row["id"])
        return groups

    # ---- pure functions --------------------------------------------------
    def test_haversine_and_split_captures(self):
        # 1 degree of latitude is ~111.19 km
        self.assertAlmostEqual(stc.haversine_meters(0, 0, 0, 1), 111195, delta=200)
        self.assertAlmostEqual(stc.haversine_meters(0, 0, 0.001, 0), 111.2, delta=0.5)

        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        c = lambda ident, minutes, lat, lon: {
            "id": ident, "captured_at": t0 + timedelta(minutes=minutes), "lat": lat, "lon": lon,
        }
        # 0 -> 1: 10 min, ~11 m (same segment)
        # 1 -> 2: exactly 7200 s (same segment, split is strictly greater)
        # 2 -> 3: 7201 s (new segment)
        # 3 -> 4: 1 min, ~111 m (new segment)
        captures = [c("a", 0, 0, 0), c("b", 10, 0, 0.0001), c("c", 130, 0, 0.0001),
                    c("d", 130 + 7210 / 60.0, 0, 0.0001), c("e", 130 + 7210 / 60.0 + 1, 0, 0.0011)]
        groups = stc.split_captures(captures)
        self.assertEqual([[x["id"] for x in g] for g in groups],
                         [["a", "b", "c"], ["d"], ["e"]])

        # exactly 2h gap does not split (uses minutes=0,120)
        captures2 = [c("a", 0, 0, 0), c("b", 120, 0, 0)]
        self.assertEqual(len(stc.split_captures(captures2)), 1)

        # distance just above threshold splits (~111 m)
        captures3 = [c("a", 0, 0, 0), c("b", 1, 0, 0.001)]
        self.assertEqual(len(stc.split_captures(captures3)), 2)
        captures4 = [c("a", 0, 0, 0), c("b", 1, 0, 0.0005)]  # ~56 m
        self.assertEqual(len(stc.split_captures(captures4)), 1)

    # ---- integration -----------------------------------------------------
    def test_processes_session_sets_fields_hulls_and_job_log(self):
        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        session_id = self._new_session(created_at=t0 - timedelta(days=2))
        c1 = self._add_capture(session_id, t0, 0.0, 0.0)
        c2 = self._add_capture(session_id, t0 + timedelta(minutes=10), 0.0, 0.0001)  # ~11 m
        c3 = self._add_capture(session_id, t0 + timedelta(hours=3), 0.0, 0.0001)  # time split
        c4 = self._add_capture(session_id, t0 + timedelta(hours=3, minutes=5), 0.0, 0.002)  # ~211 m split
        c5 = self._add_capture(session_id, t0 + timedelta(hours=3, minutes=6), 0.0, 0.00201)  # ~1 m

        run_id = self._run_id()
        result = stc.process_pending_sessions(self.conn, limit=100000, run_id=run_id)
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["sessions_selected"], 1)
        self.assertEqual(result["sessions_processed"], 1)
        self.assertEqual(result["captures"], 5)
        self.assertEqual(result["segments"], 3)

        session = self._query(
            "SELECT processed_at, start_time FROM field_data.session WHERE id = %s", (session_id,)
        )[0]
        self.assertIsNotNone(session["processed_at"])
        self.assertEqual(session["start_time"], t0)

        segments = self._segments(session_id)
        self.assertEqual(len(segments), 3)
        for seg in segments:
            self.assertEqual(seg["geom_type"], "POLYGON")
            self.assertTrue(seg["valid"])
            self.assertFalse(seg["empty"])
            self.assertGreater(float(seg["area"]), 0)

        groups = self._capture_groups(session_id)
        self.assertEqual(
            [sorted(g[1], key=str) for g in groups],
            [sorted([c1, c2], key=str), [c3], sorted([c4, c5], key=str)],
        )
        # segment time bounds
        self.assertEqual(segments[0]["starts_at"], t0)
        self.assertEqual(segments[0]["ends_at"], t0 + timedelta(minutes=10))
        self.assertEqual(segments[1]["starts_at"], t0 + timedelta(hours=3))
        self.assertEqual(segments[1]["ends_at"], t0 + timedelta(hours=3))
        self.assertEqual(segments[2]["starts_at"], t0 + timedelta(hours=3, minutes=5))
        self.assertEqual(segments[2]["ends_at"], t0 + timedelta(hours=3, minutes=6))

        # nothing left without a segment
        unsegmented = self._query(
            "SELECT count(*) AS n FROM field_data.raw_capture WHERE session_id = %s AND session_segment_id IS NULL",
            (session_id,),
        )[0]["n"]
        self.assertEqual(unsegmented, 0)

        # job log: one per-session row and one run row for this run_id
        logs = self._query(
            "SELECT job_type, job_details FROM field_data.field_data_job_log WHERE job_details->>'run_id' = %s",
            (run_id,),
        )
        self.assertEqual(len(logs), 2)
        self.assertTrue(all(l["job_type"] == stc.JOB_TYPE for l in logs))
        by_entity = {l["job_details"]["entity_type"]: l["job_details"] for l in logs}
        self.assertEqual(by_entity["session"]["entity_id"], str(session_id))
        self.assertEqual(by_entity["session"]["segments"], 3)
        self.assertEqual(by_entity["run"]["sessions_processed"], 1)

    def test_collinear_points_get_buffered_polygon_hull(self):
        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        session_id = self._new_session(created_at=t0 - timedelta(days=2))
        self._add_capture(session_id, t0, 1.0, 1.0)
        self._add_capture(session_id, t0 + timedelta(minutes=1), 1.0, 1.00005)
        self._add_capture(session_id, t0 + timedelta(minutes=2), 1.0, 1.0001)
        run_id = self._run_id()
        result = stc.process_pending_sessions(self.conn, limit=100000, run_id=run_id)
        self.assertEqual(result["errors"], [])
        segments = self._segments(session_id)
        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0]["geom_type"], "POLYGON")
        self.assertTrue(segments[0]["valid"])
        self.assertGreater(float(segments[0]["area"]), 0)

    def test_zero_capture_session_is_marked_processed(self):
        session_id = self._new_session()
        run_id = self._run_id()
        result = stc.process_pending_sessions(self.conn, limit=100000, run_id=run_id)
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["sessions_no_captures"], 1)
        session = self._query(
            "SELECT processed_at, start_time FROM field_data.session WHERE id = %s", (session_id,)
        )[0]
        self.assertIsNotNone(session["processed_at"])
        self.assertIsNone(session["start_time"])
        self.assertEqual(len(self._segments(session_id)), 0)
        logs = self._query(
            "SELECT job_details FROM field_data.field_data_job_log WHERE job_details->>'run_id' = %s AND job_details->>'entity_type' = 'session'",
            (run_id,),
        )
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]["job_details"]["status"], "no_captures")

    def test_rerun_is_idempotent_and_replaces_segments_without_duplicates(self):
        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        session_id = self._new_session(created_at=t0 - timedelta(days=2))
        self._add_capture(session_id, t0, 0.0, 0.0)
        self._add_capture(session_id, t0 + timedelta(minutes=1), 0.0, 0.0001)
        self._add_capture(session_id, t0 + timedelta(hours=3), 0.0, 0.0001)
        self._add_capture(session_id, t0 + timedelta(hours=3, minutes=1), 0.0, 0.0002)

        run1 = self._run_id()
        r1 = stc.process_pending_sessions(self.conn, limit=100000, run_id=run1)
        self.assertEqual(r1["sessions_processed"], 1)
        segs1 = self._segments(session_id)
        self.assertEqual(len(segs1), 2)
        seg_ids_1 = {s["id"] for s in segs1}

        # plain re-run: nothing selected, nothing duplicated
        run2 = self._run_id()
        r2 = stc.process_pending_sessions(self.conn, limit=100000, run_id=run2)
        self.assertEqual(r2["sessions_selected"], 0)
        self.assertEqual(r2["sessions_processed"], 0)
        self.assertEqual(len(self._segments(session_id)), 2)
        self.assertEqual({s["id"] for s in self._segments(session_id)}, seg_ids_1)

        # simulate a session being reprocessed (e.g. processed_at reset or stale state):
        # mark root flags as if a root check had run, reset processed_at, run again
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE field_data.raw_capture SET root = true, root_check_processed_at = now() WHERE session_id = %s",
                (session_id,),
            )
            cur.execute("UPDATE field_data.session SET processed_at = NULL WHERE id = %s", (session_id,))
        self.conn.commit()

        run3 = self._run_id()
        r3 = stc.process_pending_sessions(self.conn, limit=100000, run_id=run3)
        self.assertEqual(r3["sessions_processed"], 1)
        segs3 = self._segments(session_id)
        self.assertEqual(len(segs3), 2)  # still 2: old ones deleted, not duplicated
        seg_ids_3 = {s["id"] for s in segs3}
        self.assertTrue(seg_ids_1.isdisjoint(seg_ids_3))
        self.assertEqual(
            self._query(
                "SELECT count(*) AS n FROM field_data.session_segment WHERE session_id = %s",
                (session_id,),
            )[0]["n"],
            2,
        )
        # root-check columns reset so a later root-check run re-evaluates
        root_rows = self._query(
            "SELECT count(*) AS n FROM field_data.raw_capture WHERE session_id = %s AND (root IS NOT NULL OR root_check_processed_at IS NOT NULL)",
            (session_id,),
        )[0]["n"]
        self.assertEqual(root_rows, 0)

    def test_stale_segments_on_unprocessed_session_are_replaced(self):
        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        session_id = self._new_session(created_at=t0 - timedelta(days=2))
        c1 = self._add_capture(session_id, t0, 0.0, 0.0)
        self._add_capture(session_id, t0 + timedelta(minutes=1), 0.0, 0.0001)
        # stale segment from a partial earlier run, session still unprocessed
        stale_id = uuid.uuid4()
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO field_data.session_segment (id, session_id, starts_at, ends_at, processed_at, convex_hull)
                VALUES (%s, %s, %s, %s, now(), ST_Buffer(ST_SetSRID(ST_MakePoint(0, 0), 4326), 0.00001))
                """,
                (stale_id, session_id, t0, t0),
            )
            cur.execute(
                "UPDATE field_data.raw_capture SET session_segment_id = %s WHERE id = %s",
                (stale_id, c1),
            )
        self.conn.commit()

        run_id = self._run_id()
        res = stc.process_pending_sessions(self.conn, limit=100000, run_id=run_id)
        self.assertEqual(res["errors"], [])
        self.assertEqual(res["sessions_processed"], 1)
        segs = self._segments(session_id)
        self.assertEqual(len(segs), 1)
        self.assertNotEqual(segs[0]["id"], stale_id)
        stale_count = self._query(
            "SELECT count(*) AS n FROM field_data.session_segment WHERE id = %s", (stale_id,)
        )[0]["n"]
        self.assertEqual(stale_count, 0)

    def test_locked_session_is_skipped_by_concurrent_run(self):
        t0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
        session_id = self._new_session(created_at=t0 - timedelta(days=2))
        self._add_capture(session_id, t0, 0.0, 0.0)

        locker = self.psycopg2.connect(DB_URL)
        try:
            with locker.cursor() as cur:
                cur.execute(
                    "SELECT id FROM field_data.session WHERE id = %s FOR UPDATE", (session_id,)
                )
            run1 = self._run_id()
            res1 = stc.process_pending_sessions(self.conn, limit=100000, run_id=run1)
            self.assertEqual(res1["sessions_selected"], 1)
            self.assertEqual(res1["sessions_processed"], 0)
            self.assertEqual(res1["sessions_skipped"], 1)
            self.assertEqual(len(self._segments(session_id)), 0)
            locker.rollback()
        finally:
            locker.close()

        # once the lock is released the next run processes it
        run2 = self._run_id()
        res2 = stc.process_pending_sessions(self.conn, limit=100000, run_id=run2)
        self.assertEqual(res2["sessions_processed"], 1)
        self.assertEqual(len(self._segments(session_id)), 1)


if __name__ == "__main__":
    unittest.main()
