"""Top-level compatibility module for the ranking release gate."""

from .ranking_rollout_ctl import *  # noqa: F401,F403
from .ranking_rollout_ctl.contracts import (  # noqa: F401
    RankingRolloutStaleError,
    RankingVersionWithdrawnError,
    RolloutAdjudication,
    RolloutCredential,
    ReleaseApplicationRecord,
    ReceiptReplayReport,
    RouteEligibilityDecision,
)
from .ranking_rollout_ctl.service import (  # noqa: F401
    RankingReleaseService,
    RankingRolloutController,
    RankingRolloutGate,
)

RankingReleaseController = RankingRolloutController
RankingGateController = RankingRolloutController
RankingReleaseGate = RankingRolloutController
