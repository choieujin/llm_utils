from sqlalchemy import Column, Integer
from sqlalchemy.orm import declarative_base


## SQLAlchemy 1.4
@declarative_base
class Base:
    """Base class for all vector search models"""

    id = Column(Integer, primary_key=True, index=True)


## SQLAlchemy 2.0
# from sqlalchemy.orm import DeclarativeBase


# class Base(DeclarativeBase):
#     """Base class for all vector search models"""

#     id = Column(Integer, primary_key=True, index=True)
