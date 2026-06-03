from __future__ import annotations

from pathlib import Path


def test_dashboard_report_static_assets_reference_exported_marts():
    root = Path("dashboard_report")
    index = (root / "index.html").read_text(encoding="utf-8")
    app = (root / "app.js").read_text(encoding="utf-8")
    styles = (root / "styles.css").read_text(encoding="utf-8")

    assert '<script src="app.js"></script>' in index
    assert 'href="styles.css"' in index
    assert 'const DATA_ROOT = "../dashboard/data"' in app
    assert "price_trends.json" in app
    assert "ticker_sentiment.json" in app
    assert "topic_sentiment.json" in app
    assert "abnormal_volume.json" in app
    assert "sector_performance.json" in app
    assert "#priceCanvas" in app
    assert ".content-grid" in styles
