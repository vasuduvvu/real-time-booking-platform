"""
Core booking logic.

The centerpiece of this project: prevents double-booking of a slot under
concurrent requests using optimistic locking, enforced atomically by the
database via a conditional UPDATE (no application-level locks required).
"""

import time
from datetime import datetime, timedelta

from sqlalchemy import text
from sqlalchemy.orm import Session

from models import Slot, Booking, BookingStatus, Waitlist

MAX_RETRIES = 3
RETRY_BACKOFF_BASE_SECONDS = 0.05
CONFIRMATION_WINDOW_MINUTES = 10


class SlotFullError(Exception):
    """Raised when a slot has no remaining capacity."""
    pass


class BookingConflictError(Exception):
    """Raised after exhausting retries due to concurrent version conflicts."""
    pass


class SlotNotFoundError(Exception):
    pass


def book_slot(db: Session, slot_id: int, user_id: int) -> Booking:
    """
    Attempt to book a slot for a user.

    Concurrency strategy: optimistic locking via a version column.
      1. Read the slot's current version (no lock held).
      2. Issue an atomic UPDATE that only succeeds if the version still
         matches what we read AND capacity hasn't been exceeded.
      3. If another request booked the slot in between our read and write,
         the UPDATE affects 0 rows -> we detect the conflict and retry.

    This avoids holding a database lock for the duration of application
    logic (unlike SELECT ... FOR UPDATE), at the cost of needing a retry
    loop under contention.
    """
    for attempt in range(MAX_RETRIES):
        slot = db.query(Slot).filter(Slot.id == slot_id).first()
        if slot is None:
            raise SlotNotFoundError(f"Slot {slot_id} does not exist")

        if slot.booked_count >= slot.capacity:
            raise SlotFullError(f"Slot {slot_id} is full")

        expected_version = slot.version

        result = db.execute(
            text("""
                UPDATE slots
                SET booked_count = booked_count + 1,
                    version = version + 1
                WHERE id = :slot_id
                  AND version = :expected_version
                  AND booked_count < capacity
            """),
            {"slot_id": slot_id, "expected_version": expected_version}
        )

        if result.rowcount == 1:
            booking = Booking(
                slot_id=slot_id,
                user_id=user_id,
                status=BookingStatus.pending,
                confirmation_deadline=datetime.utcnow() + timedelta(minutes=CONFIRMATION_WINDOW_MINUTES)
            )
            db.add(booking)
            db.commit()
            db.refresh(booking)
            return booking

        # Conflict: someone else updated the slot between our read and write.
        db.rollback()
        time.sleep(RETRY_BACKOFF_BASE_SECONDS * (attempt + 1))

    raise BookingConflictError(
        f"Failed to book slot {slot_id} after {MAX_RETRIES} attempts due to contention"
    )


def confirm_booking(db: Session, booking_id: int) -> Booking:
    """Move a booking from pending -> confirmed, before its deadline passes."""
    booking = db.query(Booking).filter(Booking.id == booking_id).first()
    if booking is None:
        raise ValueError(f"Booking {booking_id} does not exist")

    if booking.status != BookingStatus.pending:
        raise ValueError(f"Booking {booking_id} is not pending (status={booking.status})")

    if booking.confirmation_deadline and datetime.utcnow() > booking.confirmation_deadline:
        raise ValueError(f"Booking {booking_id} confirmation deadline has passed")

    booking.status = BookingStatus.confirmed
    db.commit()
    db.refresh(booking)
    return booking


def cancel_booking(db: Session, booking_id: int) -> Booking:
    """
    Cancel a booking and release its slot capacity back, using the same
    optimistic-locking pattern in reverse (decrement booked_count).
    """
    booking = db.query(Booking).filter(Booking.id == booking_id).first()
    if booking is None:
        raise ValueError(f"Booking {booking_id} does not exist")

    if booking.status == BookingStatus.cancelled:
        return booking  # already cancelled, idempotent no-op

    for attempt in range(MAX_RETRIES):
        slot = db.query(Slot).filter(Slot.id == booking.slot_id).first()
        expected_version = slot.version

        result = db.execute(
            text("""
                UPDATE slots
                SET booked_count = booked_count - 1,
                    version = version + 1
                WHERE id = :slot_id
                  AND version = :expected_version
                  AND booked_count > 0
            """),
            {"slot_id": slot.id, "expected_version": expected_version}
        )

        if result.rowcount == 1:
            booking.status = BookingStatus.cancelled
            db.commit()
            db.refresh(booking)
            return booking

        db.rollback()
        time.sleep(RETRY_BACKOFF_BASE_SECONDS * (attempt + 1))

    raise BookingConflictError(
        f"Failed to cancel booking {booking_id} after {MAX_RETRIES} attempts due to contention"
    )


def release_expired_pending_bookings(db: Session) -> list[int]:
    """
    Find pending bookings whose confirmation deadline has passed, cancel them,
    and release their slot capacity. Intended to be called periodically by
    the job scheduler (see scheduler_jobs.py).

    Returns the list of booking IDs that were released.
    """
    now = datetime.utcnow()
    expired = (
        db.query(Booking)
        .filter(Booking.status == BookingStatus.pending)
        .filter(Booking.confirmation_deadline < now)
        .all()
    )

    released_ids = []
    for booking in expired:
        try:
            cancel_booking(db, booking.id)
            released_ids.append(booking.id)
        except BookingConflictError:
            # Leave it for the next scheduler tick; don't let one failure
            # block processing of the rest of the batch.
            continue

    return released_ids


def join_waitlist(db: Session, slot_id: int, user_id: int) -> Waitlist:
    """Add a user to the FIFO waitlist for a full slot."""
    slot = db.query(Slot).filter(Slot.id == slot_id).first()
    if slot is None:
        raise SlotNotFoundError(f"Slot {slot_id} does not exist")

    if slot.booked_count < slot.capacity:
        raise ValueError("Slot still has capacity; book directly instead of waitlisting")

    entry = Waitlist(slot_id=slot_id, user_id=user_id)
    db.add(entry)
    db.commit()
    db.refresh(entry)
    return entry


def promote_from_waitlist(db: Session, slot_id: int):
    """
    When a slot frees up capacity (e.g. after a cancellation), attempt to
    book the next FIFO waitlist entry automatically. Called by the job
    scheduler after a cancellation event.
    """
    next_entry = (
        db.query(Waitlist)
        .filter(Waitlist.slot_id == slot_id)
        .order_by(Waitlist.created_at.asc())
        .first()
    )
    if next_entry is None:
        return None

    try:
        booking = book_slot(db, slot_id, next_entry.user_id)
    except SlotFullError:
        return None

    db.delete(next_entry)
    db.commit()
    return booking
