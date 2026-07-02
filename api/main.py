"""Analytical FastAPI application serving the medical_warehouse dbt marts.

Endpoints
---------
GET /                               — health check
GET /api/reports/top-products       — most-detected product classes (YOLO)
GET /api/channels/{channel}/activity — engagement metrics for a single channel
GET /api/search/messages            — full-text keyword search across messages
GET /api/reports/visual-content     — visual-content breakdown by category & channel
GET /api/reports/summary            — high-level KPI dashboard
"""

from __future__ import annotations

import logging
import os
import time
from typing import List, Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from sqlalchemy import text
from sqlalchemy.orm import Session

from .database import get_db
from .schemas import (
    ChannelActivityRow,
    MessageSearchResult,
    SummaryStats,
    TopProductRow,
    VisualContentRow,
)

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler("logs/api_access.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("MedicalAnalyticsAPI")

# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Medical Telegram Analytics API",
    description=(
        "Analytical API serving the medical_warehouse dbt marts. "
        "Data is sourced from CheMed, Lobelia Cosmetics, and Tikvah Pharma "
        "Telegram channels."
    ),
    version="1.0.0",
)


# ---------------------------------------------------------------------------
# Middleware — request/response logging
# ---------------------------------------------------------------------------

@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log method, path, status code, and duration for every request."""
    start = time.time()
    response = await call_next(request)
    duration = time.time() - start
    logger.info(
        "method=%s path=%s status=%d duration=%.3fs",
        request.method, request.url.path, response.status_code, duration,
    )
    return response


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/", tags=["health"])
def health_check():
    """Verify the API is reachable."""
    return {"status": "ok", "message": "Medical Analytics API is running."}


@app.get(
    "/api/reports/top-products",
    response_model=List[TopProductRow],
    summary="Top detected product classes",
    tags=["reports"],
)
def get_top_products(
    limit: int = Query(10, ge=1, le=100, description="Number of rows to return"),
    db: Session = Depends(get_db),
):
    """Return the most-frequently detected object classes from YOLOv8 analysis.

    Results are ordered by detection count descending. Only classes labelled
    as *product_display* or *promotional* are included so purely lifestyle
    detections (persons without products) are excluded.
    """
    sql = text("""
        SELECT
            detected_class,
            count(*)                    AS detection_count,
            round(avg(confidence_score)::numeric, 4) AS avg_confidence
        FROM   main.fct_image_detections
        WHERE  image_category IN ('product_display', 'promotional')
          AND  detected_class <> 'none'
        GROUP  BY detected_class
        ORDER  BY detection_count DESC
        LIMIT  :limit
    """)
    try:
        rows = db.execute(sql, {"limit": limit}).mappings().all()
    except Exception as exc:
        logger.error("top-products query failed: %s", exc)
        raise HTTPException(status_code=500, detail="Database query error") from exc

    if not rows:
        logger.warning("top-products returned no rows")
    return [TopProductRow(**row) for row in rows]


@app.get(
    "/api/channels/{channel_name}/activity",
    response_model=ChannelActivityRow,
    summary="Engagement metrics for a specific channel",
    tags=["channels"],
)
def get_channel_activity(channel_name: str, db: Session = Depends(get_db)):
    """Return aggregate engagement stats for *channel_name*.

    - **channel_name**: Telegram @username (without the @ sign), e.g. `CheMed123`

    Raises **404** if the channel is not found in the warehouse.
    """
    sql = text("""
        SELECT
            c.channel_name,
            c.channel_type,
            c.total_posts,
            coalesce(sum(f.view_count), 0)    AS total_views,
            coalesce(sum(f.forward_count), 0) AS total_forwards,
            coalesce(round(avg(f.view_count)::numeric, 2), 0) AS avg_views_per_post,
            coalesce(sum(case when f.has_image then 1 else 0 end), 0) AS posts_with_images
        FROM   main.dim_channels c
        LEFT   JOIN main.fct_messages f ON c.channel_key = f.channel_key
        WHERE  lower(c.channel_name) = lower(:channel_name)
        GROUP  BY c.channel_name, c.channel_type, c.total_posts
    """)
    try:
        row = db.execute(sql, {"channel_name": channel_name}).mappings().one_or_none()
    except Exception as exc:
        logger.error("channel-activity query failed for '%s': %s", channel_name, exc)
        raise HTTPException(status_code=500, detail="Database query error") from exc

    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"Channel '{channel_name}' not found in the warehouse.",
        )
    return ChannelActivityRow(**row)


@app.get(
    "/api/search/messages",
    response_model=List[MessageSearchResult],
    summary="Full-text keyword search across all messages",
    tags=["search"],
)
def search_messages(
    query: str = Query(..., min_length=1, description="Keyword to search (case-insensitive)"),
    limit: int = Query(20, ge=1, le=200, description="Maximum results to return"),
    db: Session = Depends(get_db),
):
    """Search message text for *query* using a case-insensitive ILIKE match.

    Example: `/api/search/messages?query=paracetamol`
    """
    if not query.strip():
        raise HTTPException(status_code=400, detail="Query parameter must not be empty or whitespace.")

    logger.info("search/messages — query='%s' limit=%d", query, limit)
    sql = text("""
        SELECT
            message_id,
            channel_name,
            message_text,
            view_count,
            forward_count,
            has_image
        FROM   main.fct_messages
        WHERE  message_text ILIKE :q
        ORDER  BY view_count DESC
        LIMIT  :limit
    """)
    try:
        rows = db.execute(sql, {"q": f"%{query}%", "limit": limit}).mappings().all()
    except Exception as exc:
        logger.error("search/messages query failed: %s", exc)
        raise HTTPException(status_code=500, detail="Database query error") from exc

    if not rows:
        logger.warning("search/messages — no results for query='%s'", query)
    return [MessageSearchResult(**row) for row in rows]


@app.get(
    "/api/reports/visual-content",
    response_model=List[VisualContentRow],
    summary="Visual-content breakdown by category and channel",
    tags=["reports"],
)
def get_visual_content(
    channel_name: Optional[str] = Query(None, description="Filter by channel name (optional)"),
    db: Session = Depends(get_db),
):
    """Return YOLOv8 detection results grouped by image category and channel.

    Allows business users to answer questions such as:
    *"What proportion of Lobelia Cosmetics images are product listings vs
    promotional ads?"*
    """
    where_clause = "WHERE lower(c.channel_name) = lower(:channel_name)" if channel_name else ""
    sql = text(f"""
        SELECT
            d.image_category,
            c.channel_name,
            count(*)                              AS detection_count,
            round(avg(d.confidence_score)::numeric, 4) AS avg_confidence
        FROM   main.fct_image_detections d
        JOIN   main.dim_channels c ON d.channel_key = c.channel_key
        {where_clause}
        GROUP  BY d.image_category, c.channel_name
        ORDER  BY detection_count DESC
    """)
    params = {"channel_name": channel_name} if channel_name else {}
    try:
        rows = db.execute(sql, params).mappings().all()
    except Exception as exc:
        logger.error("visual-content query failed: %s", exc)
        raise HTTPException(status_code=500, detail="Database query error") from exc

    return [VisualContentRow(**row) for row in rows]


@app.get(
    "/api/reports/summary",
    response_model=SummaryStats,
    summary="High-level KPI dashboard",
    tags=["reports"],
)
def get_summary(db: Session = Depends(get_db)):
    """Return top-level KPIs across all channels for dashboard use."""
    sql = text("""
        SELECT
            count(*)                               AS total_messages,
            coalesce(sum(view_count), 0)           AS total_views,
            avg(view_count)::int                   AS avg_views_per_post,
            coalesce(sum(case when has_image then 1 else 0 end), 0) AS total_images
        FROM main.fct_messages
    """)
    det_sql = text("SELECT count(*) AS total_detections FROM main.fct_image_detections")
    try:
        row = db.execute(sql).mappings().first()
        det_row = db.execute(det_sql).mappings().first()
    except Exception as exc:
        logger.error("summary query failed: %s", exc)
        raise HTTPException(status_code=500, detail="Database query error") from exc

    return SummaryStats(
        total_messages=row["total_messages"],
        total_views=row["total_views"],
        avg_views_per_post=row["avg_views_per_post"],
        total_images=row["total_images"],
        total_detections=det_row["total_detections"],
    )
