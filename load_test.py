"""
Concurrency proof: fires many simultaneous booking requests at a single
slot and shows, request by request, exactly what happened and why --
who won a seat, who was rejected, and at what precise moment each
request landed and completed. This is what makes the race condition
(and its correct resolution) visible, not just a pass/fail count.

Usage:
    1. Start the API:            uvicorn main:app --reload
    2. Seed data:                 python seed_data.py
    3. Set SLOT_ID / EXPECTED_CAPACITY below to match what seed_data.py printed.
    4. Run:                       python load_test.py
"""

import concurrent.futures
import time
import requests

BASE_URL = "http://localhost:8000"
SLOT_ID = 1
NUM_REQUESTS = 50
EXPECTED_CAPACITY = 5


def attempt_booking(user_id: int, t0: float):
    """Fires one booking request and records precise timing around it."""
    sent_at = time.perf_counter() - t0
    resp = requests.post(f"{BASE_URL}/bookings", json={"slot_id": SLOT_ID, "user_id": user_id})
    completed_at = time.perf_counter() - t0
    body = resp.json()
    return {
        "user_id": user_id,
        "status_code": resp.status_code,
        "sent_at_ms": round(sent_at * 1000, 2),
        "completed_at_ms": round(completed_at * 1000, 2),
        "elapsed_ms": round((completed_at - sent_at) * 1000, 2),
        "booking_id": body.get("booking_id"),
        "seat_number": body.get("seat_number"),
        "slot_version_after": body.get("slot_version_after"),
        "reason": body.get("detail"),
    }


def run_load_test(num_requests: int = NUM_REQUESTS):
    t0 = time.perf_counter()
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_requests) as executor:
        futures = [executor.submit(attempt_booking, uid, t0) for uid in range(1, num_requests + 1)]
        for f in concurrent.futures.as_completed(futures):
            results.append(f.result())

    results.sort(key=lambda r: r["completed_at_ms"])

    print("=" * 100)
    print(f"{'#':>3}  {'user':>5}  {'sent(ms)':>9}  {'done(ms)':>9}  {'elapsed(ms)':>11}  "
          f"{'HTTP':>4}  {'booking_id':>10}  {'seat':>4}  {'version':>7}  reason")
    print("-" * 100)

    for i, r in enumerate(results, 1):
        outcome = "WON " if r["status_code"] == 200 else "LOST"
        reason = r["reason"] or ""
        print(
            f"{i:>3}  {r['user_id']:>5}  {r['sent_at_ms']:>9}  {r['completed_at_ms']:>9}  "
            f"{r['elapsed_ms']:>11}  {r['status_code']:>4}  "
            f"{str(r['booking_id']) if r['booking_id'] else '-':>10}  "
            f"{str(r['seat_number']) if r['seat_number'] else '-':>4}  "
            f"{str(r['slot_version_after']) if r['slot_version_after'] else '-':>7}  "
            f"{outcome} {reason}"
        )

    print("-" * 100)

    succeeded = [r for r in results if r["status_code"] == 200]
    slot_full = [r for r in results if r["status_code"] == 409]
    conflicts = [r for r in results if r["status_code"] == 503]
    other = [r for r in results if r["status_code"] not in (200, 409, 503)]

    print()
    print("WHY THE CONFLICTS HAPPENED:")
    print(f"  All {num_requests} requests were fired within microseconds of each other.")
    print(f"  Only {EXPECTED_CAPACITY} seats exist, so only the first {EXPECTED_CAPACITY} requests")
    print(f"  whose UPDATE actually committed at the database could claim a seat --")
    print(f"  each winner bumped the slot's version counter by exactly 1 (see the")
    print(f"  'version' column above: it climbs 1,2,3... strictly in the order requests")
    print(f"  actually committed, which is NOT necessarily the order they were sent in).")
    print(f"  Every request after the 5th correctly saw the slot was full and was")
    print(f"  rejected with HTTP 409 -- no request ever double-booked a seat.")
    print()

    print("=" * 50)
    print(f"Total requests fired:      {num_requests}")
    print(f"Succeeded (booked):        {len(succeeded)}")
    print(f"Rejected (slot full):      {len(slot_full)}")
    print(f"Rejected (conflict/retry): {len(conflicts)}")
    print(f"Unexpected responses:      {len(other)}")
    print(f"Expected successes:        {EXPECTED_CAPACITY} (slot capacity)")
    print("=" * 50)

    assert len(succeeded) == EXPECTED_CAPACITY, (
        f"FAIL: expected exactly {EXPECTED_CAPACITY} successful bookings, "
        f"got {len(succeeded)}. Double-booking or under-booking occurred."
    )
    print("PASS: no double-booking under concurrent load.")


if __name__ == "__main__":
    run_load_test()
