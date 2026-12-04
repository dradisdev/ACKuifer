"""F-1: feedback sent through the /feedback form (migration 005).

Holds only what the privacy page promises: the message, what it's about, the page it
was sent from and the email address if one was given. Never an IP address.
"""

from sqlalchemy import Column, DateTime, Integer, String, Text, func

from app.database import Base


class Feedback(Base):
    __tablename__ = "feedback"

    id = Column(Integer, primary_key=True, autoincrement=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    topic = Column(String, nullable=False)
    message = Column(Text, nullable=False)
    page = Column(String, nullable=True)
    email = Column(String, nullable=True)
