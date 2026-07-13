"""
FastAPI application exposing the booking platform's REST + WebSocket API.

Run with:
    uvicorn main:app --reload
"""

import json
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect, Response
from pydantic import BaseModel
from sqlalchemy.orm import Session

from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from database import get_db, init_db
from models import Provider, Slot, Booking, User, BookingStatus, Waitlist
import booking_service as bs
import real_scheduler
import auth
import rate_limiter
import event_publisher
import cache

import os

app = FastAPI(title="Real-Time Scheduling and Booking Platform")

# Identifies which backend instance handled a request -- used to prove
# the load balancer is actually distributing traffic across instances,
# not just routing everything to one. Set via env var when starting each
# instance.
INSTANCE_ID = os.getenv("INSTANCE_ID", "unknown")


@app.middleware("http")
async def add_instance_header(request, call_next):
    response = await call_next(request)
    response.headers["X-Served-By-Instance"] = INSTANCE_ID
    return response


@app.get("/health")
def health_check():
    """Used by the load balancer / gateway to check this instance is alive,
    and by us to prove which instance served a given request."""
    return {"status": "ok", "instance_id": INSTANCE_ID}

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup():
    init_db()


# ---------------------------------------------------------------------------
# WebSocket connection manager — one "room" per provider for live updates
# ---------------------------------------------------------------------------

class ConnectionManager:
    def __init__(self):
        self.rooms: dict[int, list[WebSocket]] = {}

    async def connect(self, provider_id: int, ws: WebSocket):
        await ws.accept()
        self.rooms.setdefault(provider_id, []).append(ws)

    def disconnect(self, provider_id: int, ws: WebSocket):
        if provider_id in self.rooms and ws in self.rooms[provider_id]:
            self.rooms[provider_id].remove(ws)

    async def broadcast(self, provider_id: int, message: dict):
        for ws in self.rooms.get(provider_id, []):
            try:
                await ws.send_text(json.dumps(message, default=str))
            except Exception:
                pass  # dropped connection; will be cleaned up on next disconnect


manager = ConnectionManager()


@app.websocket("/ws/providers/{provider_id}")
async def provider_ws(websocket: WebSocket, provider_id: int):
    await manager.connect(provider_id, websocket)
    try:
        while True:
            await websocket.receive_text()  # keep-alive; client doesn't need to send anything meaningful
    except WebSocketDisconnect:
        manager.disconnect(provider_id, websocket)


# ---------------------------------------------------------------------------
# Pydantic schemas
# ---------------------------------------------------------------------------

class ProviderCreate(BaseModel):
    name: str
    service_type: Optional[str] = None


class UserCreate(BaseModel):
    name: str
    email: str


class SlotCreate(BaseModel):
    provider_id: int
    start_time: datetime
    end_time: datetime
    capacity: int = 1


class BookingRequest(BaseModel):
    slot_id: int
    user_id: int


class WaitlistRequest(BaseModel):
    slot_id: int
    user_id: int


class RegisterRequest(BaseModel):
    name: str
    email: str
    password: str


class LoginRequest(BaseModel):
    email: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: int


# ---------------------------------------------------------------------------
# Provider / User setup endpoints
# ---------------------------------------------------------------------------

@app.post("/providers")
def create_provider(req: ProviderCreate, db: Session = Depends(get_db)):
    provider = Provider(name=req.name, service_type=req.service_type)
    db.add(provider)
    db.commit()
    db.refresh(provider)
    return {"id": provider.id, "name": provider.name}


@app.post("/users")
def create_user(req: UserCreate, db: Session = Depends(get_db)):
    user = User(name=req.name, email=req.email)
    db.add(user)
    db.commit()
    db.refresh(user)
    return {"id": user.id, "name": user.name, "email": user.email}


# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------

@app.post("/auth/register", response_model=TokenResponse)
def register(req: RegisterRequest, db: Session = Depends(get_db)):
    existing = db.query(User).filter(User.email == req.email).first()
    if existing:
        raise HTTPException(status_code=400, detail="Email already registered")

    user = User(
        name=req.name,
        email=req.email,
        hashed_password=auth.hash_password(req.password),
    )
    db.add(user)
    db.commit()
    db.refresh(user)

    token = auth.create_access_token(user.id)
    return {"access_token": token, "token_type": "bearer", "user_id": user.id}


@app.post("/auth/login", response_model=TokenResponse)
def login(req: LoginRequest, db: Session = Depends(get_db)):
    # Rate limit login attempts per email to slow down brute-force guessing,
    # regardless of which IP the attempts come from. 5 attempts, refilling
    # at 1 every 12 seconds (5 per minute).
    allowed, remaining = rate_limiter.check_rate_limit(
        key=f"ratelimit:login:{req.email}",
        capacity=5,
        refill_rate_per_sec=5 / 60,
    )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="Too many login attempts. Please wait before trying again.",
            headers={"Retry-After": "12"},
        )

    user = db.query(User).filter(User.email == req.email).first()
    if user is None or user.hashed_password is None:
        raise HTTPException(status_code=401, detail="Invalid email or password")
    if not auth.verify_password(req.password, user.hashed_password):
        raise HTTPException(status_code=401, detail="Invalid email or password")

    token = auth.create_access_token(user.id)
    return {"access_token": token, "token_type": "bearer", "user_id": user.id}


@app.get("/auth/me")
def read_current_user(current_user: User = Depends(auth.get_current_user)):
    return {"id": current_user.id, "name": current_user.name, "email": current_user.email}


# ---------------------------------------------------------------------------
# Slot management
# ---------------------------------------------------------------------------

@app.post("/slots")
def create_slot(req: SlotCreate, db: Session = Depends(get_db)):
    slot = Slot(
        provider_id=req.provider_id,
        start_time=req.start_time,
        end_time=req.end_time,
        capacity=req.capacity,
        booked_count=0,
        version=0,
    )
    db.add(slot)
    db.commit()
    db.refresh(slot)
    cache.invalidate_slots_cache(slot.provider_id)
    return _slot_to_dict(slot)


@app.get("/providers/{provider_id}/slots")
def list_slots(provider_id: int, response: Response, db: Session = Depends(get_db)):
    cached = cache.get_cached_slots(provider_id)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    slots = db.query(Slot).filter(Slot.provider_id == provider_id).all()
    data = [_slot_to_dict(s) for s in slots]
    cache.set_cached_slots(provider_id, data)
    response.headers["X-Cache"] = "MISS"
    return data


def _slot_to_dict(slot: Slot) -> dict:
    return {
        "id": slot.id,
        "provider_id": slot.provider_id,
        "start_time": slot.start_time,
        "end_time": slot.end_time,
        "capacity": slot.capacity,
        "booked_count": slot.booked_count,
        "available": slot.capacity - slot.booked_count,
    }


# ---------------------------------------------------------------------------
# Booking endpoints — the centerpiece
# ---------------------------------------------------------------------------

@app.post("/bookings")
async def create_booking(req: BookingRequest, db: Session = Depends(get_db)):
    try:
        booking = bs.book_slot(db, req.slot_id, req.user_id)
    except bs.SlotNotFoundError:
        raise HTTPException(status_code=404, detail="Slot not found")
    except bs.SlotFullError:
        raise HTTPException(status_code=409, detail="Slot is fully booked")
    except bs.BookingConflictError:
        raise HTTPException(status_code=503, detail="High contention, please retry")

    slot = db.query(Slot).filter(Slot.id == req.slot_id).first()
    booking.slot = slot  # attach for the scheduler (needs slot.start_time)
    real_scheduler.schedule_jobs_for_new_booking(booking)
    await manager.broadcast(slot.provider_id, {
        "event": "slot_updated",
        "slot_id": slot.id,
        "booked_count": slot.booked_count,
        "capacity": slot.capacity,
    })

    event_publisher.publish_event("booking.created", {
        "booking_id": booking.id,
        "user_id": booking.user_id,
        "slot_id": slot.id,
        "provider_id": slot.provider_id,
    })

    cache.invalidate_slots_cache(slot.provider_id)

    return {
        "booking_id": booking.id,
        "status": booking.status,
        "confirmation_deadline": booking.confirmation_deadline,
        "seat_number": slot.booked_count,       # e.g. "you got seat 3 of 5"
        "slot_version_after": slot.version,     # proves each winner bumped the version once
    }


@app.post("/bookings/{booking_id}/confirm")
def confirm_booking(booking_id: int, db: Session = Depends(get_db)):
    try:
        booking = bs.confirm_booking(db, booking_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"booking_id": booking.id, "status": booking.status}


@app.post("/bookings/{booking_id}/cancel")
async def cancel_booking_endpoint(booking_id: int, db: Session = Depends(get_db)):
    try:
        booking = bs.cancel_booking(db, booking_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except bs.BookingConflictError:
        raise HTTPException(status_code=503, detail="High contention, please retry")

    slot = db.query(Slot).filter(Slot.id == booking.slot_id).first()

    # Attempt to promote a waitlisted user now that a spot opened up.
    promoted = bs.promote_from_waitlist(db, slot.id)

    await manager.broadcast(slot.provider_id, {
        "event": "slot_updated",
        "slot_id": slot.id,
        "booked_count": slot.booked_count,
        "capacity": slot.capacity,
    })

    event_publisher.publish_event("booking.cancelled", {
        "booking_id": booking.id,
        "user_id": booking.user_id,
        "slot_id": slot.id,
    })

    if promoted:
        await manager.broadcast(slot.provider_id, {
            "event": "waitlist_promoted",
            "slot_id": slot.id,
            "promoted_user_id": promoted.user_id,
            "promoted_booking_id": promoted.id,
        })
        event_publisher.publish_event("waitlist.promoted", {
            "booking_id": promoted.id,
            "user_id": promoted.user_id,
            "slot_id": slot.id,
        })

    cache.invalidate_slots_cache(slot.provider_id)

    return {
        "booking_id": booking.id,
        "cancelled_by_user_id": booking.user_id,
        "status": booking.status,
        "promoted_booking_id": promoted.id if promoted else None,
        "promoted_user_id": promoted.user_id if promoted else None,
    }


@app.get("/users/{user_id}/bookings")
def list_user_bookings(user_id: int, db: Session = Depends(get_db)):
    bookings = db.query(Booking).filter(Booking.user_id == user_id).all()
    return [
        {
            "id": b.id,
            "slot_id": b.slot_id,
            "status": b.status,
            "confirmation_deadline": b.confirmation_deadline,
        }
        for b in bookings
    ]


# ---------------------------------------------------------------------------
# Waitlist endpoints
# ---------------------------------------------------------------------------

@app.post("/waitlist")
def join_waitlist(req: WaitlistRequest, db: Session = Depends(get_db)):
    try:
        entry = bs.join_waitlist(db, req.slot_id, req.user_id)
    except bs.SlotNotFoundError:
        raise HTTPException(status_code=404, detail="Slot not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"waitlist_id": entry.id, "slot_id": entry.slot_id, "user_id": entry.user_id}


@app.get("/slots/{slot_id}/waitlist")
def list_slot_waitlist(slot_id: int, db: Session = Depends(get_db)):
    entries = (
        db.query(Waitlist)
        .filter(Waitlist.slot_id == slot_id)
        .order_by(Waitlist.created_at.asc())
        .all()
    )
    return [{"waitlist_id": e.id, "user_id": e.user_id, "joined_at": e.created_at} for e in entries]


# ---------------------------------------------------------------------------
# Serve the frontend (static/index.html) at the root
# ---------------------------------------------------------------------------

@app.get("/debug/scheduled-jobs")
def debug_scheduled_jobs():
    """Introspection endpoint: proves the scheduler is really running real jobs."""
    jobs = real_scheduler.scheduler.get_jobs()
    return [
        {"id": j.id, "next_run_time": j.next_run_time, "func": j.func.__name__}
        for j in jobs
    ]


app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def serve_frontend():
    from fastapi.responses import FileResponse
    return FileResponse("static/index.html")
