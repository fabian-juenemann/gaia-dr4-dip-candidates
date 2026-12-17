"""Adapters return normalized archival data, without survey-specific matching logic."""


def bulk_adapters():
    """Local producers for the known survey snapshots, keyed by their registered names."""
    from .ogle import Ogle
    from .ps1 import PanStarrs1
    from .wise import Neowise

    return {adapter.survey: adapter for adapter in (Neowise, PanStarrs1, Ogle)}


def survey_policy(survey):
    """Resolve the scoring policy shared by production snapshots and KA cases."""
    from .base import Adapter, SurveyPolicy

    name = survey.lower()
    if name == "atlas":
        from .atlas import AtlasSnapshot

        return AtlasSnapshot.policy
    if name == "ztf":
        from .ztf import HMJD_ALLOWANCE_SECONDS

        return SurveyPolicy(timing_uncertainty_seconds=HMJD_ALLOWANCE_SECONDS, require_comparison=True)
    # TESS and unregistered synthetic surveys use the generic adapter policy.
    return bulk_adapters().get(name, Adapter).policy
