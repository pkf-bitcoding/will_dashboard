from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from django.conf import settings

_engine = None
_session_factory = None


def get_async_engine():
    global _engine
    if _engine is None:
        db = settings.DATABASES["default"]
        url = (
            f"postgresql+asyncpg://{db['USER']}:{db['PASSWORD']}"
            f"@{db['HOST']}:{db['PORT']}/{db['NAME']}"
        )
        _engine = create_async_engine(url, echo=False, pool_size=5, max_overflow=10)
    return _engine


def get_async_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        engine = get_async_engine()
        _session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return _session_factory
