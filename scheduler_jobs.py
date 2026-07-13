"""
Integration point between the booking platform and your distributed job
scheduler project.

This module defines the job functions/handlers. Wire these up to your
scheduler's job registry however it expects (decorator, registry dict,
message-queue consumer, etc).

Replace the `# TODO: wire to your scheduler` lines with your actual
scheduler's API calls.
"""

from datetime import timedelta
from database import SessionLocal
from booking_service import (
    release_expired_pending_bookings,
    promote_from_waitlist,
    cancel_booking,
)
from models import Booking, BookingStatus


def job_send_reminder(booking_id: int):
    """
    Scheduled at booking creation time for (start_time - 24h) and
    (start_time - 1h). Sends a reminder notification to the user.
    """
    db = SessionLocal()
    try:
        booking = db.query(Booking).filter(Booking.id == booking_id).first()
        if booking is None or booking.status != BookingStatus.confirmed:
            return

        print(f"[REMINDER] Booking {booking.id} for user {booking.user_id} "
              f"at slot {booking.slot_id} is coming up.")
    finally:
        db.close()


def job_auto_cancel_if_unconfirmed(booking_id: int):
    """
    Scheduled at booking creation time for run_at = confirmation_deadline.
    If the booking is still 'pending' when this fires, cancel it and
    release the slot capacity, then attempt to promote from the waitlist.
    """
    db = SessionLocal()
    try:
        booking = db.query(Booking).filter(Booking.id == booking_id).first()
        if booking is None or booking.status != BookingStatus.pending:
            return

        slot_id = booking.slot_id
        cancel_booking(db, booking_id)
        promote_from_waitlist(db, slot_id)
    finally:
        db.close()


def job_sweep_expired_bookings():
    """
    Recurring job (e.g. every 5 minutes) that catches any pending bookings
    whose deadline passed without the one-off cancel job firing.
    """
    db = SessionLocal()
    try:
        released_booking_ids = release_expired_pending_bookings(db)

        for booking_id in released_booking_ids:
            booking = db.query(Booking).filter(Booking.id == booking_id).first()
            if booking:
                promote_from_waitlist(db, booking.slot_id)
    finally:
        db.close()


def schedule_jobs_for_new_booking(scheduler, booking):
    """
    Call this right after a booking is created (in the API layer) to
    register its associated jobs with your distributed job scheduler.
    """
    slot = booking.slot

    scheduler.schedule(
        job_name="auto_cancel_if_unconfirmed",
        run_at=booking.confirmation_deadline,
        payload={"booking_id": booking.id},
    )

    scheduler.schedule(
        job_name="send_reminder",
        run_at=slot.start_time - timedelta(hours=24),
        payload={"booking_id": booking.id},
    )

    scheduler.schedule(
        job_name="send_reminder",
        run_at=slot.start_time - timedelta(hours=1),
        payload={"booking_id": booking.id},
    )
