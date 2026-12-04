"""Top-level compatibility module for the M8 ranking rollout controller."""

from .ranking_rollout_ctl import *  # noqa: F401,F403
from .ranking_rollout_ctl.contracts import (  # noqa: F401
    RankingRolloutStaleError,
    RankingVersionWithdrawnError,
    RolloutCredential,
    RolloutAdjudication,
    RouteEligibilityDecision,
    ReleaseApplicationRecord,
    ReceiptReplayReport,
)
from .ranking_rollout_ctl.service import (  # noqa: F401
    RankingReleaseService,
    RankingRolloutController,
    RankingRolloutGate,
)

RankingReleaseService = RankingRolloutController
RankingRolloutGate = RankingRolloutController
