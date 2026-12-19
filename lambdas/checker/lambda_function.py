import json
from datetime import datetime, timedelta

BASE_BUFFER = 5          # minutes of safety margin
STALE_EXTRA_BUFFER = 5   # extra margin if the data is old
STALE_AFTER = 15         # data older than this (minutes) counts as stale


def parse(t):
    return datetime.fromisoformat(t)


def walk_times(trip, station):
    """Return (best_case, worst_case) minutes to change platforms."""
    p1, p2 = trip.get("t1_platform"), trip.get("t2_platform")
    if p1 and p2:
        gap = abs(int(p1) - int(p2))
        walk = 3 + 1.5 * gap
        walk = min(walk, station["worst"])
        return walk, walk                     # platforms known: one number
    return station["best"], station["worst"]  # unknown: a range


def evaluate(trip, delay_min, data_age_min, station):
    new_arrival = parse(trip["t1_arrival"]) + timedelta(minutes=delay_min)
    time_left = (parse(trip["t2_departure"]) - new_arrival).total_seconds() / 60

    best, worst = walk_times(trip, station)
    buffer = BASE_BUFFER + (STALE_EXTRA_BUFFER if data_age_min > STALE_AFTER else 0)

    if time_left < best:
        level = "will_miss"
    elif time_left < worst + buffer:
        level = "at_risk"
    else:
        level = "safe"

    return {
        "level": level,
        "time_left_min": round(time_left, 1),
        "walk_best_min": best,
        "walk_worst_min": worst,
        "buffer_min": buffer,
        "platforms_known": bool(trip.get("t1_platform") and trip.get("t2_platform")),
    }


def lambda_handler(event, context):
    result = evaluate(
        event["trip"], event["delay_min"], event["data_age_min"], event["station"]
    )
    return {"statusCode": 200, "body": json.dumps(result)}