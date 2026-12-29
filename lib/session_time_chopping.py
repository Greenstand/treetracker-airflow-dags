"""Session time chopping for treetracker field data (policy version session_segmentation_v1).

Splits a field_data.session into session_segment rows whenever consecutive raw
captures (ordered by captured_at) are more than ``time_gap_seconds`` apart in
time or more than ``distance_meters`` apart in distance. Each segment stores
the convex hull (Polygon, 4326) of its capture points; segments with a point or
collinear hull are buffered by ``buffer_degrees`` (~1.1 m for 0.00001 degrees).

Re-run safety
-------------
- Only sessions with ``processed_at IS NULL`` and older than ``min_age_hours``
  are picked up, so a completed run is a no-op when repeated.
- Each session is processed in its own transaction, locking the session row
  with ``SELECT ... FOR UPDATE SKIP LOCKED``: concurrent runs cannot process the
  same session twice (the loser skips it).
- Any existing ``session_segment`` rows for the session being processed are
  deleted and ``raw_capture.session_segment_id`` is reset first, so a session
  left with stale/partial segments can never end up with duplicate or orphaned
  segments.
- Root-check columns (``root``, ``root_check_processed_at``) of re-chopped
  captures are reset to NULL so a later root-check run re-evaluates them.
- Successful runs write per-session and run-level rows to
  ``field_data.field_data_job_log`` with ``job_type = 'session_segmentation_v1'``.
"""

import json
import math
import uuid

import psycopg2
import psycopg2.extras

psycopg2.extras.register_uuid()

JOB_TYPE = "session_segmentation_v1"

DEFAULT_LIMIT = 3000
DEFAULT_MIN_AGE_HOURS = 24
DEFAULT_TIME_GAP_SECONDS = 7200
DEFAULT_DISTANCE_METERS = 100.0
DEFAULT_BUFFER_DEGREES = 0.00001

EARTH_RADIUS_METERS = 6371008.8

# One SQL statement builds the hull from lon/lat arrays:
# - >2 non-collinear points -> polygon convex hull
# - 1 point / 2 points / collinear points -> buffered hull so the result is always a Polygon(4326)
_INSERT_SEGMENT_SQL = """
INSERT INTO field_data.session_segment
    (id, session_id, starts_at, ends_at, processed_at, convex_hull)
SELECT %s, %s, %s, %s, now(),
       CASE WHEN GeometryType(hull.geom) = 'POLYGON' AND ST_Area(hull.geom) > 0
            THEN hull.geom
            ELSE ST_Buffer(hull.geom, %s)
       END
FROM (
    SELECT ST_ConvexHull(ST_Collect(ST_SetSRID(ST_MakePoint(t.lon, t.lat), 4326))) AS geom
    FROM unnest(%s::float8[], %s::float8[]) AS t(lon, lat)
) AS hull
RETURNING id
"""


def haversine_meters(lon1, lat1, lon2, lat2):
    """Great-circle distance in meters between two WGS84 points."""
    lon1, lat1, lon2, lat2 = map(
        math.radians, (float(lon1), float(lat1), float(lon2), float(lat2))
    )
    dlon = lon2 - lon1
    dlat = lat2 - lat1
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    )
    return 2 * EARTH_RADIUS_METERS * math.asin(min(1.0, math.sqrt(a)))


def split_captures(
    captures,
    time_gap_seconds=DEFAULT_TIME_GAP_SECONDS,
    distance_meters=DEFAULT_DISTANCE_METERS,
):
    """Split captures (ordered by captured_at) into segment groups.

    A new segment starts when the gap from the previous capture is strictly
    greater than ``time_gap_seconds`` or strictly greater than
    ``distance_meters``.
    """
    segments = []
    current = []
    previous = None
    for capture in captures:
        if previous is not None:
            time_gap = (capture["captured_at"] - previous["captured_at"]).total_seconds()
            distance = haversine_meters(
                previous["lon"], previous["lat"], capture["lon"], capture["lat"]
            )
            if time_gap > time_gap_seconds or distance > distance_meters:
                segments.append(current)
                current = []
        current.append(capture)
        previous = capture
    if current:
        segments.append(current)
    return segments


def _job_log_enabled(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('field_data.field_data_job_log') IS NOT NULL")
        enabled = cur.fetchone()[0]
    conn.commit()
    return bool(enabled)


def _insert_job_log(cur, details):
    cur.execute(
        "INSERT INTO field_data.field_data_job_log (job_type, job_details) VALUES (%s, %s::jsonb)",
        (JOB_TYPE, json.dumps(details, default=str)),
    )


def process_session(
    conn,
    session_id,
    time_gap_seconds=DEFAULT_TIME_GAP_SECONDS,
    distance_meters=DEFAULT_DISTANCE_METERS,
    buffer_degrees=DEFAULT_BUFFER_DEGREES,
    run_id=None,
    reprocess=False,
    log_job=True,
):
    """Chop one session into segments inside its own transaction.

    Returns a dict with status: processed | skipped_locked_or_missing |
    skipped_already_processed. When ``reprocess=True`` a session that already
    has ``processed_at`` is re-chopped (stale segments are replaced).
    """
    run_id = str(run_id or uuid.uuid4())
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT id, processed_at FROM field_data.session WHERE id = %s FOR UPDATE SKIP LOCKED",
            (session_id,),
        )
        row = cur.fetchone()
        if row is None:
            conn.rollback()
            return {
                "session_id": str(session_id),
                "status": "skipped_locked_or_missing",
                "captures": 0,
                "segments": 0,
            }
        if row["processed_at"] is not None and not reprocess:
            conn.rollback()
            return {
                "session_id": str(session_id),
                "status": "skipped_already_processed",
                "captures": 0,
                "segments": 0,
            }

        cur.execute(
            """
            SELECT id, lat, lon, captured_at
            FROM field_data.raw_capture
            WHERE session_id = %s
            ORDER BY captured_at ASC, id ASC
            """,
            (session_id,),
        )
        captures = cur.fetchall()

        # Re-run safety: clear any existing segmentation/root-check state for this session.
        cur.execute(
            """
            UPDATE field_data.raw_capture
            SET session_segment_id = NULL,
                root = NULL,
                root_check_processed_at = NULL
            WHERE session_id = %s
              AND (session_segment_id IS NOT NULL
                   OR root IS NOT NULL
                   OR root_check_processed_at IS NOT NULL)
            """,
            (session_id,),
        )
        cur.execute("DELETE FROM field_data.session_segment WHERE session_id = %s", (session_id,))

        if not captures:
            cur.execute(
                "UPDATE field_data.session SET processed_at = now() WHERE id = %s",
                (session_id,),
            )
            if log_job:
                _insert_job_log(
                    cur,
                    {
                        "run_id": run_id,
                        "entity_type": "session",
                        "entity_id": str(session_id),
                        "status": "no_captures",
                        "captures": 0,
                        "segments": 0,
                    },
                )
            conn.commit()
            return {
                "session_id": str(session_id),
                "status": "processed_no_captures",
                "captures": 0,
                "segments": 0,
            }

        groups = split_captures(
            captures, time_gap_seconds=time_gap_seconds, distance_meters=distance_meters
        )
        for group in groups:
            segment_id = uuid.uuid4()
            lons = [float(c["lon"]) for c in group]
            lats = [float(c["lat"]) for c in group]
            cur.execute(
                _INSERT_SEGMENT_SQL,
                (
                    segment_id,
                    session_id,
                    group[0]["captured_at"],
                    group[-1]["captured_at"],
                    buffer_degrees,
                    lons,
                    lats,
                ),
            )
            cur.execute(
                "UPDATE field_data.raw_capture SET session_segment_id = %s WHERE id = ANY(%s::uuid[])",
                (segment_id, [c["id"] for c in group]),
            )

        cur.execute(
            """
            UPDATE field_data.session
            SET start_time = %s, processed_at = now()
            WHERE id = %s
            """,
            (captures[0]["captured_at"], session_id),
        )
        if log_job:
            _insert_job_log(
                cur,
                {
                    "run_id": run_id,
                    "entity_type": "session",
                    "entity_id": str(session_id),
                    "status": "processed",
                    "captures": len(captures),
                    "segments": len(groups),
                    "params": {
                        "time_gap_seconds": time_gap_seconds,
                        "distance_meters": distance_meters,
                        "buffer_degrees": buffer_degrees,
                    },
                },
            )
        conn.commit()
        return {
            "session_id": str(session_id),
            "status": "processed",
            "captures": len(captures),
            "segments": len(groups),
        }


def process_pending_sessions(
    conn,
    limit=DEFAULT_LIMIT,
    min_age_hours=DEFAULT_MIN_AGE_HOURS,
    time_gap_seconds=DEFAULT_TIME_GAP_SECONDS,
    distance_meters=DEFAULT_DISTANCE_METERS,
    buffer_degrees=DEFAULT_BUFFER_DEGREES,
    run_id=None,
):
    """Process up to ``limit`` unprocessed sessions older than ``min_age_hours``.

    Returns a summary dict. Per-session errors are collected in ``errors``;
    successful sessions are committed independently (the job can be re-run
    safely).
    """
    run_id = str(run_id or uuid.uuid4())
    params = {
        "limit": limit,
        "min_age_hours": min_age_hours,
        "time_gap_seconds": time_gap_seconds,
        "distance_meters": distance_meters,
        "buffer_degrees": buffer_degrees,
    }
    result = {
        "run_id": run_id,
        "job_type": JOB_TYPE,
        "params": params,
        "sessions_selected": 0,
        "sessions_processed": 0,
        "sessions_no_captures": 0,
        "sessions_skipped": 0,
        "captures": 0,
        "segments": 0,
        "errors": [],
    }
    log_job = _job_log_enabled(conn)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT id
            FROM field_data.session
            WHERE processed_at IS NULL
              AND created_at < now() - make_interval(hours => %s)
            ORDER BY created_at ASC, id ASC
            LIMIT %s
            """,
            (min_age_hours, limit),
        )
        session_ids = [row[0] for row in cur.fetchall()]
    conn.commit()
    result["sessions_selected"] = len(session_ids)

    for session_id in session_ids:
        try:
            outcome = process_session(
                conn,
                session_id,
                time_gap_seconds=time_gap_seconds,
                distance_meters=distance_meters,
                buffer_degrees=buffer_degrees,
                run_id=run_id,
                log_job=log_job,
            )
        except Exception as exc:  # keep going with other sessions; report at the end
            conn.rollback()
            result["errors"].append({"session_id": str(session_id), "error": str(exc)})
            continue
        status = outcome["status"]
        if status == "processed":
            result["sessions_processed"] += 1
            result["captures"] += outcome["captures"]
            result["segments"] += outcome["segments"]
        elif status == "processed_no_captures":
            result["sessions_no_captures"] += 1
        else:
            result["sessions_skipped"] += 1

    if log_job:
        try:
            with conn.cursor() as cur:
                _insert_job_log(
                    cur,
                    {
                        "run_id": run_id,
                        "entity_type": "run",
                        "status": "completed_with_errors" if result["errors"] else "completed",
                        "sessions_selected": result["sessions_selected"],
                        "sessions_processed": result["sessions_processed"],
                        "sessions_no_captures": result["sessions_no_captures"],
                        "sessions_skipped": result["sessions_skipped"],
                        "captures": result["captures"],
                        "segments": result["segments"],
                        "errors": result["errors"],
                        "params": params,
                    },
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    return result
