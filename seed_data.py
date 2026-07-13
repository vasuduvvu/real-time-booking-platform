"""
Seeds a provider, a slot (capacity=5), and a batch of users so you can
immediately run load_test.py against a real slot.
"""

from datetime import datetime, timedelta
from database import SessionLocal, init_db
from models import Provider, Slot, User

init_db()
db = SessionLocal()

provider = Provider(name="Dr. Smith's Clinic", service_type="consultation")
db.add(provider)
db.commit()
db.refresh(provider)

slot = Slot(
    provider_id=provider.id,
    start_time=datetime.utcnow() + timedelta(days=1),
    end_time=datetime.utcnow() + timedelta(days=1, hours=1),
    capacity=5,
    booked_count=0,
    version=0,
)
db.add(slot)
db.commit()
db.refresh(slot)

for i in range(1, 51):
    db.add(User(name=f"Test User {i}", email=f"user{i}@example.com"))
db.commit()

print(f"Created provider id={provider.id}")
print(f"Created slot id={slot.id} with capacity={slot.capacity}")
print("Created 50 test users (id 1-50)")
print()
print(f"Update SLOT_ID = {slot.id} in load_test.py, then run: python load_test.py")

db.close()
