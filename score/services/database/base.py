from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from contextlib import contextmanager
from sqlalchemy.pool import QueuePool, NullPool
import os


DATABASE_URL = "postgresql://cardpythone:puth0ne%40321@35.246.44.152:5933/cardpanel"
#DATABASE_URL = "postgresql://postgres:Score12345@35.226.75.72:5432/UATDB"
#DATABASE_URL = "postgresql+psycopg2://score23dec:score54321@35.176.50.206:5432/panel"

# Main engine for the gunicorn worker process (QueuePool for connection reuse)
engine = create_engine(
    DATABASE_URL,
    echo=True,
    poolclass=QueuePool,
    pool_size=5,
    max_overflow=10,
    pool_timeout=30,
    pool_pre_ping=True,
    connect_args={
        "sslmode": "require",
    },
)

# Separate engine for ProcessPoolExecutor workers — forked processes cannot
# share the parent's pooled connections (TCP sockets become stale after fork).
# NullPool creates a fresh connection per query, safe across process boundaries.
_subprocess_engine = create_engine(
    DATABASE_URL,
    echo=False,
    poolclass=NullPool,
    connect_args={
        "sslmode": "require",
    },
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
_SubprocessSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=_subprocess_engine)

# Record the PID of the process that created the engine.
# Forked child processes will have a different PID.
_main_pid = os.getpid()

@contextmanager
def get_db_session():
    # If we're in a forked subprocess (ProcessPoolExecutor), use NullPool engine
    # to avoid using parent's stale pooled TCP connections.
    if os.getpid() != _main_pid:
        session = _SubprocessSessionLocal()
    else:
        session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception as e:
        session.rollback()
        print(f"Session rollback due to: {e}")
        raise
    finally:
        session.close()

DB_CONNECTION=None