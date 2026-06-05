"""
Events Transformer  (bronze → silver)
=======================================
Flattens raw Ticketmaster Discovery API responses into one flat record per
event, ready for the DW loader to split into fact_events + dimension tables.

Bronze structure:
    source:   "ticketmaster_events"
    metadata: {"city": "zurich", "country": "Switzerland",
               "country_code": "CH", "is_mock": false}
    payload:  {
        "_embedded": {
            "events": [
                {
                    "id": "G5vYZ9Y2eZ8bP",
                    "name": "Coldplay: Music of the Spheres",
                    "url": "https://www.ticketmaster.ch/...",
                    "dates": {
                        "start": {"localDate": "2026-07-12", "localTime": "20:00:00"},
                        "status": {"code": "onsale"}
                    },
                    "classifications": [
                        {"segment": {"name": "Music"},
                         "genre":   {"name": "Rock"},
                         "subGenre": {"name": "Pop"}}
                    ],
                    "priceRanges": [{"min": 75.0, "max": 250.0, "currency": "CHF"}],
                    "_embedded": {
                        "venues": [
                            {"id": "KovZpZA7AAEA",
                             "name": "Letzigrund Stadion",
                             "city": {"name": "Zurich"},
                             "country": {"name": "Switzerland",
                                         "countryCode": "CH"},
                             "location": {"latitude": "47.3826",
                                          "longitude": "8.5041"}}
                        ],
                        "attractions": [
                            {"id": "K8vZ91718f0", "name": "Coldplay",
                             "classifications": [{"segment": {"name": "Music"},
                                                  "genre":   {"name": "Rock"}}]}
                        ]
                    }
                }
            ]
        },
        "page": {"totalElements": 1, "totalPages": 1}
    }

Silver output: one flat dict per event with all foreign keys resolved.
"""

import logging

logger = logging.getLogger(__name__)


def _safe_float(value) -> float | None:
    if value is None:
        return None
    try:
        return round(float(value), 6)
    except (ValueError, TypeError):
        return None


def _first(lst: list, default=None):
    return lst[0] if lst else default


def transform_events(payload: dict, metadata: dict, ingested_at: str) -> list[dict]:
    """
    Flatten Ticketmaster events into silver records.

    Returns a list of flat dicts — one per event.
    """
    if not isinstance(payload, dict):
        logger.warning("Unexpected events payload type: %s", type(payload))
        return []

    embedded    = payload.get("_embedded", {})
    raw_events  = embedded.get("events", [])

    if not raw_events:
        logger.info("No events in payload.")
        return []

    city         = metadata.get("city")
    country      = metadata.get("country")
    country_code = metadata.get("country_code")
    is_mock      = metadata.get("is_mock", False)

    records = []
    for ev in raw_events:
        # ── dates ─────────────────────────────────────────────────────────────
        dates_start  = ev.get("dates", {}).get("start", {})
        event_date   = dates_start.get("localDate")
        event_time   = dates_start.get("localTime")
        event_status = ev.get("dates", {}).get("status", {}).get("code")

        # ── classification ────────────────────────────────────────────────────
        classifications = ev.get("classifications", [])
        first_cls  = _first(classifications, {})
        segment    = first_cls.get("segment",  {}).get("name")
        genre      = first_cls.get("genre",    {}).get("name")
        sub_genre  = first_cls.get("subGenre", {}).get("name")

        # ── venue ─────────────────────────────────────────────────────────────
        venues    = ev.get("_embedded", {}).get("venues", [])
        venue     = _first(venues, {})
        venue_id  = venue.get("id")
        venue_name = venue.get("name")
        venue_lat = _safe_float(venue.get("location", {}).get("latitude"))
        venue_lon = _safe_float(venue.get("location", {}).get("longitude"))

        # ── attractions (first/headliner) ─────────────────────────────────────
        attractions    = ev.get("_embedded", {}).get("attractions", [])
        first_attr     = _first(attractions, {})
        attraction_id  = first_attr.get("id")
        attraction_name = first_attr.get("name")
        attraction_count = len(attractions)

        # ── prices ────────────────────────────────────────────────────────────
        price_ranges = ev.get("priceRanges", [])
        first_price  = _first(price_ranges, {})
        price_min    = _safe_float(first_price.get("min"))
        price_max    = _safe_float(first_price.get("max"))
        currency     = first_price.get("currency")

        records.append({
            "event_id":          ev.get("id"),
            "event_name":        ev.get("name"),
            "event_url":         ev.get("url"),
            "event_date":        event_date,
            "event_time":        event_time,
            "event_status":      event_status,
            "city":              city,
            "country":           country,
            "country_code":      country_code,
            "segment":           segment,
            "genre":             genre,
            "sub_genre":         sub_genre,
            "venue_id":          venue_id,
            "venue_name":        venue_name,
            "venue_latitude":    venue_lat,
            "venue_longitude":   venue_lon,
            "attraction_id":     attraction_id,
            "attraction_name":   attraction_name,
            "attraction_count":  attraction_count,
            "price_min":         price_min,
            "price_max":         price_max,
            "currency":          currency,
            "is_mock":           is_mock,
            "ingested_at_utc":   ingested_at,
        })

    logger.info("Transformed %d events for %s", len(records), city)
    return records
