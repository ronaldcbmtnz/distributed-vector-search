#!/usr/bin/env bash
# The fault and load campaign of phase 3 (plan phase 3, B2): a warm-up run and then every entry of
# experiments/scenarios_f3.yaml, each on a fresh cluster, archived at the end with its record.md
# in experiments/results/f3/. The logic, and what makes a run usable: experiments/exp_native.py.
#
#   experiments/campaign_f3.sh                       # all of them (make campaign-f3)
#   experiments/campaign_f3.sh F1 F15                # some, by name or course ID
#   experiments/campaign_f3.sh --rehearsal --warmup 0 F0-prueba    # try it, archive nothing
#
# Needs the predictions committed, a clean tree and the docker group. Only one at a time on the
# machine: two campaigns at once would spoil each other's times.
set -eu
cd "$(dirname "$0")/.."
exec "${PY:-.venv/bin/python}" -m experiments.exp_native campaign "$@"
