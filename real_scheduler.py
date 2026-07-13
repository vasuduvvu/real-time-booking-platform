"""
Real scheduler wiring using APScheduler.

This replaces the previously-stubbed `schedule_jobs_for_new_booking` TODO
with an actually-running background scheduler. In production you'd swap
this module out for your standalone Distributed Job Scheduler project;
for this project it runs in-process so the reminder/auto-cancel/
waitlist-promotion behavior is genuinely live and demoable.
"""

from datetime import datetime, timedelta
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.jobstores.memory import MemoryJobStore

from database import SessionLocal
from booking_service import cancel_booking, promote_from_waitlist, BookingConflictError
from models import Booking, BookingStatus

scheduler = BackgroundScheduler(jobstores={"default": MemoryJobStore()})
scheduler.start()


def _job_send_reminder(booking_id: int):
    db = SessionLocal()
    try:
        booking = db.query(Booking).filter(Booking.id == booking_id).first()
        if booking is None or booking.status != BookingStatus.confirmed:
            return
        print(f"[REMINDER] {datetime.utcnow().isoformat()} -- "
              f"booking {booking.id} (user {booking.user_id}, slot {booking.slot_id}) is coming up")
    finally:
        db.close()


def _job_auto_cancel_if_unconfirmed(booking_id: int):
    db = SessionLocal()
    try:
        booking = db.query(Booking).filter(Booking.id == booking_id).first()
        if booking is None or booking.status != BookingStatus.pending:
            return
        slot_id = booking.slot_id
        try:
            cancel_booking(db, booking_id)
            print(f"[AUTO-CANCEL] {datetime.utcnow().isoformat()} -- "
                  f"booking {booking_id} expired unconfirmed, released slot {slot_id}")
        except BookingConflictError:
            return
        promoted = promote_from_waitlist(db, slot_id)
        if promoted:
            print(f"[WAITLIST-PROMOTED] {datetime.utcnow().isoformat()} -- "
                  f"user {promoted.user_id} auto-booked into freed slot {slot_id}")
    finally:
        db.close()


def schedule_jobs_for_new_booking(booking) -> None:
    scheduler.add_job(
        _job_auto_cancel_if_unconfirmed,
        "date",
        run_date=booking.confirmation_deadline,
        args=[booking.id],
        id=f"auto_cancel_{booking.id}",
        replace_existing=True,
    )

    slot = booking.slot
    reminder_24h = slot.start_time - timedelta(hours=24)
    reminder_1h = slot.start_time - timedelta(hours=1)

    now = datetime.utcnow()
    if reminder_24h > now:
        scheduler.add_job(
            _job_send_reminder, "date", run_date=reminder_24h,
            args=[booking.id], id=f"reminder24_{booking.id}", replace_existing=True,
        )
    if reminder_1h > now:
        scheduler.add_job(
            _job_send_reminder, "date", run_date=reminder_1h,
            args=[booking.id], id=f"reminder1_{booking.id}", replace_existing=True,
        )


def sweep_expired_bookings_job():
    from booking_service import release_expired_pending_bookings
    db = SessionLocal()
    try:
        released = release_expired_pending_bookings(db)
        for booking_id in released:
            booking = db.query(Booking).filter(Booking.id == booking_id).first()
            if booking:
                promote_from_waitlist(db, booking.slot_id)
        if released:
            print(f"[SWEEP] {datetime.utcnow().isoformat()} -- released {len(released)} expired booking(s)")
    finally:
        db.close()


scheduler.add_job(
    sweep_expired_bookings_job, "interval", minutes=1,
    id="sweep_expired_bookings", replace_existing=True,
)
