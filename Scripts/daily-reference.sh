#!/usr/bin/env bash
# The daily reference record (reference-history.py): every listed future's and option's dates, the option tick tables and the
# front months, one file each per CME business date under the environment's Config root. Run by cron at 16:10 Chicago, after
# CME's business date turns at 16:00; a rerun on the same business date rewrites that date's files. Independent of the trading
# server: it never touches the week's staged files, and reads the newest staged secdef only for its checks. Output appends to
# <ConfigRoot>/reference-history.log.
#
# Usage: daily-reference.sh [Production|NewRelease]

set -euo pipefail

environment="${1:-Production}"
configRoot="/mnt/S/CME/$environment/Config"

# Step 1: The newest staged week's security definitions.
secdef="$(ls -d "$configRoot"/20*/secdef.dat | sort | tail -1)"

# Step 2: The record, its outcome appended to the log with the time it ran.
{
	echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') $environment, checks against $secdef"
	"$(dirname "$0")/reference-history.py" "$environment" "$secdef" "$configRoot"
} >> "$configRoot/reference-history.log" 2>&1
