"""SQLAlchemy table definitions owned by the database service.

The schema is described completely here (types, nullability, defaults,
constraints, comments and a naming convention) so that Alembic can generate
every migration automatically. Migrations are never written by hand.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    Numeric,
    Text,
    UniqueConstraint,
    column,
    false,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Explicit names keep generated constraint and index names stable across
# databases, so autogenerate does not report spurious differences.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Declarative base shared by every table of the database service."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class AbsentArticle(Base):
    """An article hidden because the supplier catalogue no longer lists it."""

    __tablename__ = "absent_articles"
    __table_args__ = (
        CheckConstraint(
            func.length(column("article")) > 0,
            name="article_not_empty",
        ),
        {"comment": "Articles hidden because the supplier no longer lists them"},
    )

    article: Mapped[str] = mapped_column(
        Text,
        primary_key=True,
        comment="Article code as it appears in the CMS",
    )
    hidden_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        comment="When the article was first hidden",
    )


class AppState(Base):
    """A named service flag or marker, for example a completed one-off import."""

    __tablename__ = "app_state"
    __table_args__ = ({"comment": "Small named markers kept by the services"},)

    key: Mapped[str] = mapped_column(
        Text,
        primary_key=True,
        comment="Marker name",
    )
    value: Mapped[str] = mapped_column(Text, comment="Marker value")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        comment="When the marker last changed",
    )


class Product(Base):
    """A shop product together with its latest known price, stock and visibility."""

    __tablename__ = "products"
    __table_args__ = (
        CheckConstraint(
            func.length(column("article")) > 0,
            name="article_not_empty",
        ),
        CheckConstraint(column("price") >= 0, name="price_not_negative"),
        CheckConstraint(column("amount") >= 0, name="amount_not_negative"),
        {"comment": "Catalogue products with their latest known state"},
    )

    article: Mapped[str] = mapped_column(
        Text,
        primary_key=True,
        comment="Article code, the identity of the product",
    )
    name: Mapped[str] = mapped_column(
        Text, server_default="", comment="Product name in the shop"
    )
    brand: Mapped[str] = mapped_column(
        Text, server_default="", index=True, comment="Brand (vendor) name"
    )
    category: Mapped[str] = mapped_column(
        Text, server_default="", index=True, comment="Catalogue folder"
    )
    price: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 2), comment="Latest retail price; empty when none is shown"
    )
    amount: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 3), comment="Latest stock quantity; empty when none is shown"
    )
    hidden: Mapped[bool] = mapped_column(
        Boolean,
        server_default=false(),
        comment="Whether the product is hidden from the storefront",
    )
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="Time of the first snapshot that contained the product",
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="Time of the latest snapshot that contained the product",
    )


class CatalogEvent(Base):
    """One recorded state of a product when it first appeared or changed.

    An event is written when the price, stock or visibility of a product
    changes, and when the product is seen for the first time. Every event
    carries the state after the change (``*_new``) and, except for the first
    sighting, the state before it (``*_old``). The history of a product can
    therefore be read from its events alone, and an estimate of sales is the
    drop between ``amount_old`` and ``amount_new``.
    """

    __tablename__ = "catalog_events"
    __table_args__ = (
        UniqueConstraint(
            "run_id",
            "article",
            name="uq_catalog_events_run_id_article",
        ),
        Index("ix_catalog_events_article_observed_at", "article", "observed_at"),
        {"comment": "History of product price, stock and visibility changes"},
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        comment="Surrogate key",
    )
    run_id: Mapped[str] = mapped_column(
        Text, comment="Pipeline run that produced the snapshot"
    )
    article: Mapped[str] = mapped_column(
        Text,
        ForeignKey("products.article", ondelete="CASCADE"),
        comment="Product the event belongs to",
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True,
        comment="Time of the snapshot in which the change was observed",
    )
    is_new: Mapped[bool] = mapped_column(
        Boolean,
        server_default=false(),
        comment="Whether this is the first time the product was seen",
    )
    price_old: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 2), comment="Price before the change"
    )
    price_new: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 2), comment="Price after the change"
    )
    amount_old: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 3), comment="Stock quantity before the change"
    )
    amount_new: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 3), comment="Stock quantity after the change"
    )
    hidden_old: Mapped[bool | None] = mapped_column(
        Boolean, comment="Visibility flag before the change"
    )
    hidden_new: Mapped[bool] = mapped_column(
        Boolean, comment="Visibility flag after the change"
    )
