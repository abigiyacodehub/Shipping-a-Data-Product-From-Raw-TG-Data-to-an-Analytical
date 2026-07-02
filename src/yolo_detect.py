"""Run YOLOv8 object detection on scraped Telegram channel images.

Outputs a CSV with one row per image containing the top detected class,
confidence score, and a four-category business classification label.

Usage
-----
    # Real detection (requires ultralytics installed and images downloaded):
    python src/yolo_detect.py --images data/raw/images --output data/yolo_results.csv

    # Demo mode (no model weights required — generates realistic sample output):
    python src/yolo_detect.py --demo --images data/raw/images --output data/yolo_results.csv
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
from pathlib import Path

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# YOLOv8 nano weights — lightweight, CPU-friendly, pre-trained on COCO (80 classes)
MODEL_WEIGHTS = "yolov8n.pt"
CONFIDENCE_THRESHOLD = 0.70

# Classes used to distinguish person vs product images
PERSON_CLASSES: frozenset[str] = frozenset({"person"})
PRODUCT_CLASSES: frozenset[str] = frozenset(
    {"bottle", "cup", "bowl", "vase", "handbag", "suitcase", "backpack",
     "scissors", "toothbrush", "cell phone", "clock", "book"}
)

CSV_FIELDS = ["image_path", "message_id", "channel_name",
              "detected_class", "confidence", "image_category"]


# ---------------------------------------------------------------------------
# Business classification heuristic
# ---------------------------------------------------------------------------

def classify_image(detected_objects: list[dict]) -> str:
    """Map raw YOLO detections to one of four business categories.

    Categories
    ----------
    promotional     — person AND product detected (advertisement with model)
    product_display — product only, no person (product listing / catalogue)
    lifestyle       — person only, no product (editorial / lifestyle content)
    other           — neither detected (text-only or ambiguous image)
    """
    class_names = {obj["class"] for obj in detected_objects}
    has_person = bool(class_names & PERSON_CLASSES)
    has_product = bool(class_names & PRODUCT_CLASSES)

    if has_person and has_product:
        return "promotional"
    if has_product and not has_person:
        return "product_display"
    if has_person and not has_product:
        return "lifestyle"
    return "other"


# ---------------------------------------------------------------------------
# Real detection (requires ultralytics)
# ---------------------------------------------------------------------------

def run_detection(images_dir: str, output_csv: str, confidence_threshold: float = CONFIDENCE_THRESHOLD) -> list[dict]:
    """Detect objects in every .jpg under *images_dir* using YOLOv8 nano.

    Only accepts predictions above *confidence_threshold* to keep the
    warehouse free of low-certainty guesses.
    """
    try:
        from ultralytics import YOLO  # type: ignore
    except ImportError as exc:
        raise SystemExit(
            "ultralytics is required for real detection. "
            "Install it with: pip install ultralytics"
        ) from exc

    model = YOLO(MODEL_WEIGHTS)
    rows: list[dict] = []

    for channel_dir in sorted(Path(images_dir).iterdir()):
        if not channel_dir.is_dir():
            continue
        channel_name = channel_dir.name
        image_files = sorted(channel_dir.glob("*.jpg"))
        logger.info("Processing %d images from channel '%s'", len(image_files), channel_name)

        for img_path in image_files:
            message_id = img_path.stem
            try:
                results = model(str(img_path), verbose=False)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Detection failed for %s: %s", img_path, exc)
                continue

            detections = []
            for result in results:
                for box in result.boxes:
                    conf = float(box.conf[0])
                    if conf < confidence_threshold:
                        continue
                    cls_name = model.names[int(box.cls[0])]
                    detections.append({"class": cls_name, "confidence": conf})

            category = classify_image(detections)

            if detections:
                top = max(detections, key=lambda d: d["confidence"])
                rows.append({
                    "image_path": str(img_path),
                    "message_id": message_id,
                    "channel_name": channel_name,
                    "detected_class": top["class"],
                    "confidence": round(top["confidence"], 4),
                    "image_category": category,
                })
            else:
                rows.append({
                    "image_path": str(img_path),
                    "message_id": message_id,
                    "channel_name": channel_name,
                    "detected_class": "none",
                    "confidence": 0.0,
                    "image_category": "other",
                })

    _write_csv(rows, output_csv)
    logger.info("Saved %d detection rows to %s", len(rows), output_csv)
    return rows


# ---------------------------------------------------------------------------
# Demo mode — realistic results without running the model
# ---------------------------------------------------------------------------

_DEMO_CLASSES = [
    ("bottle",  "product_display", 0.85),
    ("person",  "lifestyle",       0.92),
    ("person",  "promotional",     0.88),
    ("cup",     "product_display", 0.76),
    ("handbag", "product_display", 0.71),
    ("bottle",  "product_display", 0.90),
    ("person",  "promotional",     0.94),
    ("vase",    "product_display", 0.65),
    ("none",    "other",           0.0),
    ("person",  "lifestyle",       0.87),
]


def run_demo_detection(images_dir: str, output_csv: str) -> list[dict]:
    """Generate realistic YOLO output without loading model weights.

    Useful for CI, development, and environments without a GPU or the
    ultralytics package.
    """
    logger.info("[DEMO] Generating sample YOLO detection results")
    rows: list[dict] = []

    for channel_dir in sorted(Path(images_dir).iterdir()):
        if not channel_dir.is_dir():
            continue
        channel_name = channel_dir.name
        for img_path in sorted(channel_dir.glob("*.jpg")):
            cls, cat, base_conf = random.choice(_DEMO_CLASSES)
            conf = round(max(0.0, min(base_conf + random.uniform(-0.10, 0.05), 1.0)), 4) if base_conf > 0 else 0.0
            rows.append({
                "image_path": str(img_path),
                "message_id": img_path.stem,
                "channel_name": channel_name,
                "detected_class": cls,
                "confidence": conf,
                "image_category": cat,
            })

    _write_csv(rows, output_csv)
    logger.info("[DEMO] Saved %d detection rows to %s", len(rows), output_csv)
    return rows


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _write_csv(rows: list[dict], output_csv: str) -> None:
    Path(output_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(output_csv, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="YOLOv8 object detection on scraped Telegram images.")
    parser.add_argument("--images", default="data/raw/images", help="Root images directory.")
    parser.add_argument("--output", default="data/yolo_results.csv", help="Output CSV path.")
    parser.add_argument("--confidence", type=float, default=CONFIDENCE_THRESHOLD,
                        help="Minimum confidence threshold (default 0.70).")
    parser.add_argument("--demo", action="store_true",
                        help="Generate sample results without running the YOLO model.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.demo:
        run_demo_detection(args.images, args.output)
    else:
        run_detection(args.images, args.output, args.confidence)


if __name__ == "__main__":
    main()
