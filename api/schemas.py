"""Pydantic response models for the Analytical API."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class TopProductRow(BaseModel):
    """A single row returned by GET /api/reports/top-products."""

    model_config = ConfigDict(from_attributes=True)

    detected_class: str = Field(..., description="YOLO object class label (e.g. 'bottle')")
    detection_count: int = Field(..., description="Total number of detections for this class")
    avg_confidence: float = Field(..., description="Average detection confidence (0–1)")


class ChannelActivityRow(BaseModel):
    """A single row returned by GET /api/channels/{channel_name}/activity."""

    model_config = ConfigDict(from_attributes=True)

    channel_name: str
    channel_type: str
    total_posts: int
    total_views: int
    total_forwards: int
    avg_views_per_post: float
    posts_with_images: int


class MessageSearchResult(BaseModel):
    """A single message returned by GET /api/search/messages."""

    model_config = ConfigDict(from_attributes=True)

    message_id: int
    channel_name: str
    message_text: str
    view_count: int
    forward_count: int
    has_image: bool


class VisualContentRow(BaseModel):
    """A single row returned by GET /api/reports/visual-content."""

    model_config = ConfigDict(from_attributes=True)

    image_category: str = Field(..., description="promotional | product_display | lifestyle | other")
    channel_name: str
    detection_count: int
    avg_confidence: float


class SummaryStats(BaseModel):
    """Response model for the /api/reports/summary convenience endpoint."""

    model_config = ConfigDict(from_attributes=True)

    total_messages: int
    total_views: int
    avg_views_per_post: Optional[int]
    total_images: int
    total_detections: int
