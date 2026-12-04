from collections import Counter


def check_reservations(conn, event_id, receipts, *, allow_unresolved=False):
    rows = conn.execute(
        """
        SELECT request_id, seat_id, user_id, status
        FROM reservation_requests
        WHERE event_id = %s
        """,
        (event_id,),
    ).fetchall()
    bookings = Counter(seat_id for _, seat_id, _, status in rows if status == "confirmed")
    overbooked = [seat_id for seat_id, count in bookings.items() if count > 1]
    if overbooked:
        raise AssertionError(f"Seats with multiple confirmations: {overbooked}")

    completions = {str(request_id): (seat_id, user_id, status) for request_id, seat_id, user_id, status in rows}
    if len(completions) != len(rows):
        raise AssertionError("PostgreSQL returned duplicate request IDs")
    counts = Counter(status for _, _, status in completions.values())
    if not allow_unresolved and counts["pending"]:
        raise AssertionError("PostgreSQL still has pending requests")

    expected = {
        receipt["request_id"]: (receipt["seat_id"], receipt["user_id"], receipt["status"])
        for receipt in receipts
    }
    if len(receipts) != len(expected):
        raise AssertionError("The client captured duplicate request IDs")
    unresolved = {key for key, (_, _, status) in expected.items() if status == "unresolved"}
    if unresolved and not allow_unresolved:
        raise AssertionError(f"The client has {len(unresolved)} unresolved requests")

    missing = expected.keys() - completions.keys() - unresolved
    unexpected = completions.keys() - expected.keys()
    mismatches = []
    for key in expected.keys() & completions.keys():
        seat_id, user_id, reported_status = expected[key]
        stored_seat, stored_user, stored_status = completions[key]
        if (seat_id, user_id) != (stored_seat, stored_user) or (
            key not in unresolved and reported_status != stored_status
        ):
            mismatches.append(key)
    if missing or unexpected or mismatches:
        raise AssertionError(
            f"Client and PostgreSQL disagree: {len(missing)} missing, {len(unexpected)} unexpected, "
            f"and {len(mismatches)} mismatched requests"
        )

    client_counts = Counter(status for _, _, status in expected.values())
    print(
        f"PASS: PostgreSQL matches {len(receipts) - len(unresolved)} client decisions: "
        f"{client_counts['confirmed']} confirmed, {client_counts['rejected']} rejected, zero double-bookings"
    )
    if allow_unresolved:
        final_in_database = sum(
            key in completions and completions[key][2] in {"confirmed", "rejected"} for key in unresolved
        )
        print(
            f"Unresolved client requests: {len(unresolved)}; final in PostgreSQL: {final_in_database}; "
            f"pending in PostgreSQL: {counts['pending']}"
        )
        counts['unresolved_final_in_database'] = final_in_database
    accepted = {receipt['request_id'] for receipt in receipts if receipt.get('submit_status') == 202}
    counts['accepted'] = len(accepted)
    counts['accepted_final_in_database'] = sum(
        key in completions and completions[key][2] in {'confirmed', 'rejected'} for key in accepted
    )
    return counts
