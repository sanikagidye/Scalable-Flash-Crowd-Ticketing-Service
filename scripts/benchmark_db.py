import argparse
import json
import os
import sys

import psycopg

from .invariants import check_reservations
from .verify_day1 import create_event


def main():
    parser = argparse.ArgumentParser(description="Seed and verify the flash-crowd benchmark event")
    commands = parser.add_subparsers(dest="command", required=True)
    seed = commands.add_parser("seed")
    seed.add_argument("--name", required=True)
    seed.add_argument("--seats", type=int, required=True)
    check = commands.add_parser("check")
    check.add_argument("--event-id", type=int, required=True)
    check.add_argument("--attempts", type=int, required=True)
    check.add_argument("--allow-unresolved", action="store_true")
    check.add_argument("--json-summary", action="store_true")
    args = parser.parse_args()

    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        if args.command == "seed":
            print(create_event(conn, args.name, args.seats))
            return

        receipts = [json.loads(line.removeprefix("receipt ")) for line in sys.stdin if line.startswith("receipt ")]
        if len(receipts) != args.attempts:
            raise AssertionError(f"Expected {args.attempts} client receipts, found {len(receipts)}")
        counts = check_reservations(conn, args.event_id, receipts, allow_unresolved=args.allow_unresolved)
        requested_seats = {receipt["seat_id"] for receipt in receipts}
        if not args.allow_unresolved and counts["confirmed"] != len(requested_seats):
            raise AssertionError("Expected one confirmed booking for each seat requested in this run")
        if args.json_summary:
            print(json.dumps(counts))


if __name__ == "__main__":
    main()
