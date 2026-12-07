#!/usr/bin/env python3
"""
Refresh Intel campaign data for all 34 FIFA World Cup sponsors in Supabase.
Adds realistic variation to metrics and sentiment without full replacement.

Usage:
  python3 refresh_fifa_campaign_data.py
  railway run python3 refresh_fifa_campaign_data.py
"""

import os
import random
from datetime import datetime, timezone
from supabase import create_client

FIFA_BRANDS = [
    # Partners
    "Coca-Cola", "Adidas", "Visa", "Hyundai", "Wanda Group", "Qatar Airways",
    # Sponsors
    "Rexona", "Sure", "Degree", "McDonald's", "Pringles", "Gatorade",
    "Vivo", "OnePlus", "Budweiser", "Carlsberg", "Bank of America", "QNB",
    # Supporters
    "Twitter", "NetJets", "Spotify", "EA Sports", "PlayStation", "NVIDIA",
    "Google", "Microsoft", "Canon", "Panasonic", "Kia Motors", "JetBlue",
    "Hisense", "Alibaba", "Tencent", "Manulife", "HBO Max", "Masterclass"
]


def clamp(value, lo, hi):
    return max(lo, min(hi, value))


def growth_factor():
    """Return a 5–15% multiplicative growth factor."""
    return 1 + random.uniform(0.05, 0.15)


def refresh_metrics(sb, brand_name):
    """Bump impressions/engagement_rate/sentiment_avg for all metric rows of a brand."""
    rows = sb.table("campaign_metrics").select("*").eq("brand_name", brand_name).execute().data
    if not rows:
        # Try without brand_name column (some schemas store brand differently)
        rows = sb.table("campaign_metrics").select("*").execute().data
        rows = [r for r in rows if r.get("brand") == brand_name or r.get("brand_name") == brand_name]

    updated = 0
    for row in rows:
        row_id = row.get("id")
        old_sentiment = float(row.get("sentiment_avg", 0.65))
        old_impressions = int(row.get("impressions", 0))
        old_engagement = float(row.get("engagement_rate", 0.02))

        new_sentiment = round(clamp(old_sentiment + random.uniform(-0.05, 0.05), -1.0, 1.0), 4)
        new_impressions = int(old_impressions * growth_factor())
        new_engagement = round(clamp(old_engagement * growth_factor(), 0.001, 0.99), 6)

        sentiment_trend = "up" if new_sentiment > old_sentiment else ("down" if new_sentiment < old_sentiment else "flat")

        patch = {
            "impressions": new_impressions,
            "engagement_rate": new_engagement,
            "sentiment_avg": new_sentiment,
            "sentiment_trend": sentiment_trend,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        sb.table("campaign_metrics").update(patch).eq("id", row_id).execute()
        updated += 1

    return updated


def refresh_sentiment(sb, brand_name):
    """Nudge sentiment_score for all sentiment rows of a brand."""
    rows = sb.table("campaign_sentiment").select("*").eq("brand_name", brand_name).execute().data
    if not rows:
        rows = sb.table("campaign_sentiment").select("*").execute().data
        rows = [r for r in rows if r.get("brand_name") == brand_name]

    updated = 0
    for row in rows:
        row_id = row.get("id")
        old_score = float(row.get("sentiment_score", 0.5))
        new_score = round(clamp(old_score + random.uniform(-0.05, 0.05), -1.0, 1.0), 4)

        patch = {
            "sentiment_score": new_score,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        sb.table("campaign_sentiment").update(patch).eq("id", row_id).execute()
        updated += 1

    return updated


def refresh_creatives(sb, brand_name):
    """Bump views and engagement counts on creative rows."""
    rows = sb.table("campaign_creatives").select("*").eq("brand", brand_name).execute().data
    if not rows:
        rows = sb.table("campaign_creatives").select("*").execute().data
        rows = [r for r in rows if r.get("brand") == brand_name or r.get("brand_name") == brand_name]

    updated = 0
    for row in rows:
        row_id = row.get("id")
        patch = {}

        if "views" in row and row["views"]:
            patch["views"] = int(int(row["views"]) * growth_factor())
        if "likes" in row and row["likes"]:
            patch["likes"] = int(int(row["likes"]) * growth_factor())
        if "shares" in row and row["shares"]:
            patch["shares"] = int(int(row["shares"]) * growth_factor())
        if "comments" in row and row["comments"]:
            patch["comments"] = int(int(row["comments"]) * growth_factor())

        if patch:
            patch["updated_at"] = datetime.now(timezone.utc).isoformat()
            sb.table("campaign_creatives").update(patch).eq("id", row_id).execute()
            updated += 1

    return updated


def main():
    supabase_url = os.environ["SUPABASE_URL"]
    supabase_key = os.environ["SUPABASE_KEY"]
    sb = create_client(supabase_url, supabase_key)

    print(f"\nFIFA World Cup 2026 — Campaign Data Refresh")
    print(f"{'='*55}")
    print(f"Refreshing {len(FIFA_BRANDS)} brands at {datetime.now().strftime('%Y-%m-%d %H:%M UTC')}")
    print()

    brands_updated = 0
    total_metrics = 0
    total_sentiment = 0
    total_creatives = 0

    for brand in FIFA_BRANDS:
        try:
            m = refresh_metrics(sb, brand)
            s = refresh_sentiment(sb, brand)
            c = refresh_creatives(sb, brand)

            row_count = m + s + c
            status = "OK" if row_count > 0 else "no rows found"
            print(f"  {brand:<20} metrics={m}  sentiment={s}  creatives={c}  [{status}]")

            if row_count > 0:
                brands_updated += 1
            total_metrics += m
            total_sentiment += s
            total_creatives += c

        except Exception as e:
            print(f"  {brand:<20} ERROR: {str(e)[:80]}")

    print()
    print(f"{'='*55}")
    print(f"Brands updated:    {brands_updated}/{len(FIFA_BRANDS)}")
    print(f"Metric rows:       {total_metrics}")
    print(f"Sentiment rows:    {total_sentiment}")
    print(f"Creative rows:     {total_creatives}")
    print(f"Total rows:        {total_metrics + total_sentiment + total_creatives}")
    print(f"{'='*55}\n")

    return brands_updated


if __name__ == "__main__":
    main()
