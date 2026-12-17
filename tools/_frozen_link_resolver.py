"""Frozen historical link comparisons, not used to select current events.

The pinned-event selection helpers are vendored from cat1/candidates.py at
17a7865 and are identical at a6f4448. The packet step is specific to 17a7865.
The small transitive matching helpers below are frozen with the resolver.
"""

from decimal import Decimal

BASELINE = {
    "01": "a6f4448a05595861ac4c593422e7d353eeba60e5",
    "02": "a6f4448a05595861ac4c593422e7d353eeba60e5",
    "12C": "17a786556b934d69e8efaec303cd4bed7cdf63e2",
}
COUNT_FIELDS = ("roster_sources", "old_links", "new_links", "changed_links", "old_ledger_errors")

CAMPAIGN_PROXY = "all57k_targets.parquet:"
TIMES = ("t_start", "t_peak", "t_end")
WINDOW = ("t_start_gaia", "t_peak_gaia", "t_end_gaia")
FIELDS = (*TIMES, "n_marked_transits", "transit_id", "listed_transit_ids")
TOLERANCE = Decimal("0.000005")
CAMPAIGN_PREFIXES = ("v21:", "v1:", "poolh:", "poolh_", "indep:")


def campaign_values(row):
    return dict(zip(FIELDS, [*(row[name] for name in WINDOW),
                             row["n_marked_transits"], row["transit_id"], None], strict=True))


def within_time_tolerance(a, b):
    return abs(Decimal(str(a)) - Decimal(str(b))) <= TOLERANCE


def is_campaign_key(event_id):
    return (event_id or "").lower().removeprefix("b1:").startswith(CAMPAIGN_PREFIXES)


def campaign_matches(group, identities):
    """Match exact campaign IDs, allowing only the recorded b1: prefix alias."""
    keys = {event.removeprefix("b1:") for event in identities}
    return [row for row in group if row["event_id"].removeprefix("b1:") in keys]


def campaign_proxy(legacy):
    return bool(legacy and CAMPAIGN_PROXY in (legacy.get("window_file") or ""))


def proxy_reference(legacy, targets):
    """Bind a legacy proxy only when it identifies a unique pinned roster event."""
    listed = legacy["marked_transit_ids"]
    if listed:
        peak = legacy["normalized_times"][1]
        matches = [target for target in targets if len(listed) == 1 and target["transit_id"] == listed[0]
                   and target["n_marked_transits"] == 1 and peak is not None and target["t_peak_gaia"] is not None
                   and within_time_tolerance(peak, target["t_peak_gaia"])]
    else:
        values = (*legacy["normalized_times"], legacy["n_marked"])
        matches = [target for target in targets if target["transit_id"] is None and all(
            campaign_values(target)[name] == value for name, value in zip((*TIMES, "n_marked_transits"), values))]
    return matches[0] if len(matches) == 1 else None


def detector_reference(group, ledger_event, legacy=None):
    """Use exact or prefix-equivalent identity first, then an unambiguous source-only match."""
    if ledger_event:
        exact = [row for row in group if row["event_id"] == ledger_event]
        if exact:
            return exact[0]
        aliases = [row for row in group if row["event_id"].removeprefix("b1:") ==
                   ledger_event.removeprefix("b1:")]
        if len(aliases) == 1:
            return aliases[0]
        # Never substitute a different detector event for an explicit detector identity.
        if is_campaign_key(ledger_event):
            return None
    if campaign_proxy(legacy):
        return proxy_reference(legacy, group)
    if not ledger_event and len(group) == 1:
        return group[0]
    peak = legacy["normalized_times"][1] if legacy else None
    if peak is not None:
        # A recorded peak can identify an existing roster row, never define a window.
        matches = [row for row in group if row["t_peak_gaia"] is not None
                   and round(Decimal(str(row["t_peak_gaia"])), 5) == round(Decimal(str(peak)), 5)]
        if len(matches) == 1:
            return matches[0]
    return None


def previous_link(origin, group, ledger_ids, packets, legacy):
    """Adapt the old ledger and packet steps to the pinned-target comparison."""
    if origin not in ("01", "02", "12C"):
        raise ValueError(f"No historical resolver for origin {origin}")
    event = None
    if len(ledger_ids) > 1:
        if origin != "12C":
            # Both historical builds raised on conflicting raw IDs for these origins.
            return None, True
        matches = campaign_matches(group, ledger_ids)
        if len(matches) != 1:
            return None, False
        event = matches[0]["event_id"]
    elif ledger_ids:
        event, = ledger_ids
    target = detector_reference(group, event, legacy)
    if origin == "12C" and target is None and not event and not legacy:
        matches = campaign_matches(group, [packet["event_id"] for packet in packets])
        if len(matches) == 1:
            target, = matches
    return target, False
