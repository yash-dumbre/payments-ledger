from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.config import settings

engine = create_engine(settings.database_url, pool_size=20, max_overflow=20)
SessionLocal = sessionmaker(engine, expire_on_commit=False)