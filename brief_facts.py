"""
BRIEF FACTS — plain, checkable sentences for the Miru brief.

Turns raw context into a few short, factual lines (school quiet, spend
summary, fuel status, weather) that the brief narrative can lead with.

Pure functions only: no network, no Supabase, no Flask. The caller supplies
the context dict. Every field is optional; a missing field produces no line,
never a guess.

Rules (MIRU_STEERING.md):
- Facts, not advice. Never suggest going out or buying after 9pm.
- Spend: totals and categories only, never merchant names.
- Leave the decision to the user; say what is, not what to do.
"""
from typing import Any, Dict, List, Optional


def _money(amount: float) -> str:
    return f"£{amount:,.2f}"


def school_line(school_msgs_10d: Optional[int], open_actions: Optional[int]) -> Optional[str]:
    """School status over the last 10 days.

    school_msgs_10d: count of school emails/comms received in the last 10 days.
    open_actions:    count of those that still need action.
    """
    if school_msgs_10d is None:
        return None
    if school_msgs_10d == 0:
        return "School's quiet: no messages from school in ten days."
    if not open_actions:
        return (f"School's quiet: {school_msgs_10d} messages in ten days, "
                f"nothing to act on.")
    noun = "thing" if open_actions == 1 else "things"
    return (f"School: {school_msgs_10d} messages in ten days, "
            f"{open_actions} {noun} to act on.")


def spend_line(spend: Optional[Dict[str, Any]], top_share_threshold: float = 0.5) -> Optional[str]:
    """Monthly spend summary. Names the top category only when it dominates.

    spend: the dict returned by _v2_fetch_spend — {total, count, period, breakdown}.
    """
    if not spend or not spend.get("total") or not spend.get("period"):
        return None
    total = float(spend["total"])
    if total <= 0:
        return None
    month = str(spend["period"]).split(" ")[0]  # "December 2026" -> "December"
    breakdown = spend.get("breakdown") or {}
    top_cat, top_amt = None, 0.0
    for cat, info in breakdown.items():
        amt = float(info.get("total", 0) or 0)
        if amt > top_amt:
            top_cat, top_amt = cat, amt
    base = f"Spend in {month}: {_money(total)}"
    if top_cat and top_amt / total >= top_share_threshold:
        return f"{base}, most of it on {top_cat.lower()}."
    return f"{base}."


def fuel_line(last_fill_days_ago: Optional[int], days_of_cover: int = 14) -> Optional[str]:
    """Fuel status from the date of the last recorded fill-up.

    last_fill_days_ago: 0 means today. None means no fill-up is recorded — no line.
    """
    if last_fill_days_ago is None:
        return None
    if last_fill_days_ago == 0:
        return "Fuel: filled up today, so the tank is covered for a while."
    if last_fill_days_ago <= days_of_cover:
        return f"Fuel: last filled up {last_fill_days_ago} days ago."
    return None  # old fills are not worth a line


def weather_line(rain_prob: Optional[int]) -> Optional[str]:
    """Weather in one short line, only when rain is the thing to know."""
    if rain_prob is None:
        return None
    if rain_prob <= 20:
        return "Dry: rain chance under 20%."
    if rain_prob >= 60:
        return "Rain: likely today, 60% or more."
    return None


def build_brief_facts(ctx: Dict[str, Any]) -> List[str]:
    """Return the factual lines for the brief, in priority order.

    Priority follows MIRU_STEERING.md: School > Weather > Spend > fuel.
    The caller decides how many to show; this returns all that apply.
    """
    lines = [
        school_line(ctx.get("school_msgs_10d"), ctx.get("school_open_actions")),
        weather_line(ctx.get("rain_prob")),
        spend_line(ctx.get("spend")),
        fuel_line(ctx.get("last_fill_days_ago")),
    ]
    return [l for l in lines if l]


if __name__ == "__main__":
    sample = {
        "school_msgs_10d": 20,
        "school_open_actions": 0,
        "rain_prob": 10,
        "spend": {
            "total": 311.01,
            "period": "December 2026",
            "breakdown": {"Groceries": {"total": 240.0}, "Eating out": {"total": 71.01}},
        },
        "last_fill_days_ago": 0,
    }
    for line in build_brief_facts(sample):
        print(line)
