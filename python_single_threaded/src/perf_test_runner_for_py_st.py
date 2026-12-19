#!python
# usage: uv run python -O -m src.perf_test_runner_for_py_st [--runs N | --target-num-samples N | --quick]
#            [--shuffle | --no-shuffle] [--random-seed S] [--planning-only]
#
# --runs N runs every (strategy, data size) of every challenge exactly N times (default 1); --runs 0 only refreshes
# results/<year>/challenge_strategy_registration.json.
# --quick runs each challenge's smallest sizes once, as a smoke test.
# --target-num-samples N instead runs only what is missing so that every feasible one has at least N timings in
# results/<year>/<environment>/<challenge>_py_st_runs.csv, so an interrupted run can be repeated. Cells a strategy
# declares infeasible are never scheduled.
# --planning-only prints the (strategy, size) steps that would run, and runs and records nothing.

import logging
import sys

from spark_agg_methods_common_python.perf_test_runner_common import parse_request, run_challenges_in_process
from spark_agg_methods_common_python.utils.platform import setup_logging
from src.challenges.bilevel import bilevel_runner_py_st
from src.challenges.conditional import conditional_runner_py_st
from src.challenges.sectional import sectional_runner_py_st
from src.challenges.vanilla import vanilla_runner_py_st

logger = logging.getLogger(__name__)

CHALLENGE_RUNNERS = [
    bilevel_runner_py_st.CHALLENGE_RUNNER,
    conditional_runner_py_st.CHALLENGE_RUNNER,
    sectional_runner_py_st.CHALLENGE_RUNNER,
    vanilla_runner_py_st.CHALLENGE_RUNNER,
]


def main() -> None:
    logger.info(f"Running {__file__}")
    run_challenges_in_process(
        request=parse_request(sys.argv[1:]),
        challenges=CHALLENGE_RUNNERS,
    )
    logger.info("Done!")


if __name__ == "__main__":
    setup_logging()
    try:
        main()
    except KeyboardInterrupt:
        logger.warning("Interrupted!")
