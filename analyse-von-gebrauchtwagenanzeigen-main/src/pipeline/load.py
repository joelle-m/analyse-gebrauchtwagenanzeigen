"""Step 3: LOAD — read staging JSONL, upsert into relational tables."""
from __future__ import annotations

import json
from datetime import datetime, timezone

import typer
from dotenv import load_dotenv
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src.db.bootstrap import create_all
from src.db.session import get_session
from src.db.models import Vehicle, Listing, PriceHistory
from src.pipeline.utils import logger, staging_dir


def load():
    """Read staging JSONL and upsert into vehicle/listing/price_history."""
    load_dotenv()
    create_all()

    staging_jsonl_path = staging_dir() / "cleaned.jsonl"
    if not staging_jsonl_path.exists():
        logger.error("Staging file not found: %s", staging_jsonl_path)
        raise typer.Exit(code=2)

    processed_records = 0

    with get_session() as session, staging_jsonl_path.open("r", encoding="utf-8") as jsonl_file:
        for jsonl_line in jsonl_file:
            staged_record = json.loads(jsonl_line)

            source_site = staged_record.get("source_site")
            original_ad_id = staged_record.get("original_ad_id")
            if not source_site or not original_ad_id:
                continue

            source_url = staged_record.get("source_url")
            location = staged_record.get("location")

            scraped_at = datetime.fromisoformat(staged_record["scraped_at"])
            if scraped_at.tzinfo is None:
                scraped_at = scraped_at.replace(tzinfo=timezone.utc)

            listing_upsert_stmt = (
                pg_insert(Listing)
                .values(
                    source_site=source_site,
                    original_ad_id=original_ad_id,
                    url=source_url,
                    location=location,
                    is_active=True,
                    first_seen_at=scraped_at,
                    last_seen_at=scraped_at,
                )
                .on_conflict_do_update(
                    constraint="uq_listing_source_ad",
                    set_={
                        "url": source_url,
                        "location": location,
                        "is_active": True,
                        "last_seen_at": scraped_at,
                    },
                )
                .returning(Listing.id, Listing.vehicle_id)
            )

            listing_id, vehicle_id = session.execute(listing_upsert_stmt).first()
            session.flush()

            if vehicle_id is None:
                vehicle_payload = staged_record.get("vehicle") or {}
                vehicle = Vehicle(
                    make=vehicle_payload.get("make"),
                    model=vehicle_payload.get("model"),
                    first_registration_year=vehicle_payload.get("first_registration_year"),
                    mileage_km=vehicle_payload.get("mileage_km"),
                    fuel_type=vehicle_payload.get("fuel_type"),
                    vehicle_type=vehicle_payload.get("vehicle_type"),
                    power_bhp=vehicle_payload.get("power_bhp"),
                    transmission=vehicle_payload.get("transmission"),
                    engine_size_l=vehicle_payload.get("engine_size_l"),
                    color=vehicle_payload.get("color"),
                    doors=vehicle_payload.get("doors"),
                    seats=vehicle_payload.get("seats"),
                    emission_class=vehicle_payload.get("emission_class"),
                    ulez=vehicle_payload.get("ulez"),
                    is_new_car=vehicle_payload.get("is_new_car"),
                    is_taxi=vehicle_payload.get("is_taxi"),
                )
                session.add(vehicle)
                session.flush()

                session.execute(
                    update(Listing)
                    .where(Listing.id == listing_id)
                    .values(vehicle_id=vehicle.id)
                )

            price_history_insert_stmt = (
                pg_insert(PriceHistory)
                .values(
                    listing_id=listing_id,
                    price=staged_record.get("price_amount"),
                    price_currency=staged_record.get("price_currency"),
                    recorded_at=scraped_at,
                )
                .on_conflict_do_nothing(constraint="uq_price_listing_time")
            )
            session.execute(price_history_insert_stmt)

            processed_records += 1

        session.commit()

    logger.info("Load done: %d records processed", processed_records)
