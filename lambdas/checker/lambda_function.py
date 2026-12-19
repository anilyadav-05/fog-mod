import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3

BASE_BUFFER = 5
STALE_EXTRA_BUFFER = 5
STALE_AFTER = 15

dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

TRIPS_TABLE = os.environ.get("TRIPS_TABLE", "FogTrips")
STATIONS_TABLE = os.environ.get("STATIONS_TABLE", "FogStations")
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
DEFAULT_STATION = {"best": 3, "worst": 15}


def parse(t):
    return datetime.fromisoformat(t)


def clean(value):
    """DynamoDB returns numbers as Decimal; convert to normal floats."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [clean(v) for v in value]
    return value


def walk_times(trip, station):
    p1, p2 = trip.get("t1_platform"), trip.get("t2_platform")
    if p1 and p2:
        gap = abs(int(p1) - int(p2))
        walk = min(3 + 1.5 * gap, station["worst"])
        return walk, walk
    return station["best"], station["worst"]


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


def get_delay(trip):
    """Returns (delay_minutes, data_age_minutes).
    Simulated: reads sim_delay_min from the trip. Swap in RailRadar here later."""
    return float(trip.get("sim_delay_min", 0)), 0.0


def build_message(trip, result, delay):
    if result["level"] == "will_miss":
        headline = "You will likely MISS your connection"
    else:
        headline = "Your connection is AT RISK"
    lines = [
        f"{headline} at {trip['change_station']}.",
        f"Train {trip['t1_train']} is running about {int(delay)} min late.",
        f"You have about {int(result['time_left_min'])} min before train {trip['t2_train']} departs.",
    ]
    if result["platforms_known"]:
        lines.append(f"Estimated platform change time: {int(result['walk_worst_min'])} min.")
    else:
        lines.append(
            f"Platforms not set, so platform change could take "
            f"{int(result['walk_best_min'])} to {int(result['walk_worst_min'])} min."
        )
    if trip.get("next_train"):
        lines.append(f"Next service you could take: {trip['next_train']}")
    return "\n".join(lines)


def check_all_trips():
    trips_table = dynamodb.Table(TRIPS_TABLE)
    stations_table = dynamodb.Table(STATIONS_TABLE)
    summary = []

    for raw in trips_table.scan().get("Items", []):
        trip = clean(raw)
        if trip.get("status") != "active":
            continue

        station = DEFAULT_STATION
        found = stations_table.get_item(
            Key={"station_code": trip["change_station"]}
        ).get("Item")
        if found:
            station = clean(found)

        delay, data_age = get_delay(trip)
        result = evaluate(trip, delay, data_age, station)
        level = result["level"]

        # alert only when the situation changes, so no spam every check
        alerted = False
        if level != "safe" and level != trip.get("last_level") and TOPIC_ARN:
            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject=f"Fog Mode: connection {level.replace('_', ' ')}",
                Message=build_message(trip, result, delay),
            )
            alerted = True

        trips_table.update_item(
            Key={"trip_id": raw["trip_id"]},
            UpdateExpression="SET last_level = :l, last_checked = :t",
            ExpressionAttributeValues={
                ":l": level,
                ":t": datetime.now(timezone.utc).isoformat(),
            },
        )
        summary.append(
            {"trip_id": raw["trip_id"], "level": level, "alerted": alerted}
        )

    return {"statusCode": 200, "body": json.dumps(summary)}


def lambda_handler(event, context):
    # manual test mode from step 1
    if "trip" in event:
        result = evaluate(
            event["trip"], event["delay_min"], event["data_age_min"], event["station"]
        )
        return {"statusCode": 200, "body": json.dumps(result)}
    # normal mode: check every active trip in the database
    return check_all_trips()