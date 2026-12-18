import os
from dataclasses import dataclass


DEFAULT_MONGODB_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"


@dataclass(frozen=True)
class Settings:
    mongodb_uri: str
    mongodb_database: str
    secure_cookies: bool
    session_hours: int

    @classmethod
    def from_env(cls):
        hours = int(os.getenv("SESSION_HOURS", "8"))
        if not 1 <= hours <= 168:
            raise ValueError("SESSION_HOURS must be between 1 and 168")
        return cls(
            mongodb_uri=os.getenv("CORE_MONGODB_URI", os.getenv("MONGODB_URI", DEFAULT_MONGODB_URI)),
            mongodb_database=os.getenv("CORE_MONGODB_DATABASE", "retailflow_core"),
            secure_cookies=os.getenv("SECURE_COOKIES", "false").lower() == "true",
            session_hours=hours,
        )

    def database(self):
        from app.db import Database
        return Database(self.mongodb_uri, self.mongodb_database)
