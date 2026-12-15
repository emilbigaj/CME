#!/usr/bin/env bash
# Refresh one environment's staged CME data files in /mnt/S/CME/<Environment>/Config:
#   secdef.dat  : the instrument universe (price bands and reference prices change DAILY
#                 after settlement — a stale file misprices band-anchored orders)
#   config.xml  : the market-data channel map (multicast groups and ports; changes rarely),
#                 flattened into the MDP3.json the server actually reads
#   TradingSessionList.dat : the week's market states per security group (published Sundays),
#                 flattened into the Schedule.json the server actually reads
#   MSGW_Config.xml : every market segment's gateway addresses and schema version (published daily
#                 on CME's SFTP site), flattened into the MSGW.json the order sessions take their
#                 addresses from
#   FrontMonths.json : every product's front-month future as CME's Reference Data API flags it (the
#                 Messaging Efficiency Program scores a back month at a tenth), kept at the
#                 environment's Config root rather than the week's directory because it moves at
#                 the roll: refresh it daily after 16:00 Chicago, when CME's business date turns
#   Products.json : the week's product summary, every futures product of the secdef joined with the
#                 Reference Data API, with the point value two of CME's sources agree on
#
# Downloads are skipped when CME's copy has not changed: the compressed file is kept beside
# the extracted one, stamped with CME's own modification time, and curl's time-conditional
# transfer (-z) asks the server for the file only when its clock is newer — a header
# round trip instead of a 50MB pull. A real download is validated in a scratch directory
# and moved into place with atomic renames, so a running server never sees a partial file.
# CME regenerates secdef daily around 15:50 Chicago; run this in the 16:00-17:00
# maintenance window, before the server (re)starts.
#
# The destination is one directory per trading week, so a week's instrument universe is fixed once
# staged and every restart inside that week rebuilds an identical catalog. The server passes it; a
# manual run defaults to the current week (Sunday 17:00 Chicago).
#
# Usage: fetch-config.sh [NewRelease|Cert|Production] [destinationDirectory]

set -euo pipefail

environment="${1:-NewRelease}"

# Step 1: Map our environment names onto CME's FTP directory names. The secdef universe is
# shared between New Release and Cert (CME publishes it once, under NRCert; the Cert folder
# carries only the channel map), so Cert takes its secdef from NRCert too.
case "$environment" in
	NewRelease) ftpEnv="NRCert";     secdefFtpEnv="NRCert";     scheduleFtpEnv="NRCert";     msgwEnv="NRCert" ;;
	Cert)       ftpEnv="Cert";       secdefFtpEnv="NRCert";     scheduleFtpEnv="Production"; msgwEnv="Cert" ;;   # CME serves one schedule for Production and Certification
	Production) ftpEnv="Production"; secdefFtpEnv="Production"; scheduleFtpEnv="Production"; msgwEnv="Production" ;;
	*) echo "usage: fetch-config.sh [NewRelease|Cert|Production]"; exit 2 ;;
esac
# Step 2: The week's own directory under the environment's config, unless the caller named one.
# Back up to this week's Sunday in Chicago time; Sunday before the 17:00 open still belongs to the
# week that opened seven days earlier. Same boundary as the server's CmeWeekOpen().
read -r dayOfWeek hour <<< "$(TZ=America/Chicago date +'%u %H')"   # dayOfWeek: 1=Monday .. 7=Sunday
daysBack=$(( dayOfWeek % 7 ))
(( dayOfWeek == 7 && 10#$hour < 17 )) && daysBack=7
weekOpen="$(TZ=America/Chicago date -d "$daysBack days ago" +%Y-%m-%d)"
configDir="${2:-/mnt/S/CME/$environment/Config/$weekOpen}"
mkdir -p "$configDir"
echo "Staging $environment into $configDir"

# Fetch a url only if CME's copy is newer than our reference file. Prints the outcome;
# leaves the download (stamped with CME's modification time) at the given path. CME publishes the
# same files on its SFTP site under the public configuration account; given that copy's url, a
# transfer the FTP site fails or truncates (2026-11-08: its secdef.dat.gz came 34 bytes short of
# its own announced size, every time) is fetched whole from there instead.
# fetchIfNewer <url> <referenceFile> <downloadTo> [sftpUrl] -> returns 0 if a new file was downloaded
fetchIfNewer()
{
	local url="$1" reference="$2" downloadTo="$3" sftpUrl="${4:-}"
	local timeCondition=()
	[[ -f "$reference" ]] && timeCondition=(-z "$reference")

	# A failed transfer must abort loudly — with -z, "not modified" is exit 0 and an empty file,
	# so any nonzero exit is a real error (missing file, network), not a skipped download. A
	# compressed file that arrived is also tested whole: a truncated archive fails like a lost one.
	if ! curl -sS --fail --max-time 600 -R "${timeCondition[@]}" "$url" -o "$downloadTo" || { [[ "$downloadTo" == *.gz && -s "$downloadTo" ]] && ! gzip -t "$downloadTo" 2>/dev/null; }; then
		if [[ -z "$sftpUrl" ]]; then
			echo "ERROR: fetch failed: $url"
			exit 1
		fi
		echo "  CME's FTP copy failed or arrived truncated; fetching $sftpUrl"
		source "$(dirname "$0")/cme-config-account.sh"
		if ! curl -sS --fail --max-time 600 -R -k -u "$cmeConfigAccount" "$sftpUrl" -o "$downloadTo" || { [[ "$downloadTo" == *.gz ]] && ! gzip -t "$downloadTo" 2>/dev/null; }; then
			echo "ERROR: fetch failed: $sftpUrl"
			exit 1
		fi
	fi
	if [[ ! -s "$downloadTo" ]]; then
		rm -f "$downloadTo"
		echo "  unchanged on CME's side: $(basename "$reference") (theirs: $(curl -sI "$url" | grep -i Last-Modified | cut -d' ' -f2-))"
		return 1
	fi
	return 0
}

scratch="$(mktemp -d /tmp/cme_fetch.XXXXXX)"
trap 'rm -rf "$scratch"' EXIT

# Step 3: secdef — the compressed file is the change reference; extract and sanity-check
# in scratch, then rename the pair into place.
echo "Checking secdef ($secdefFtpEnv)..."
if fetchIfNewer "ftp://ftp.cmegroup.com/SBEFix/$secdefFtpEnv/secdef.dat.gz" "$configDir/secdef.dat.gz" "$scratch/secdef.dat.gz" "sftp://sftpng.cmegroup.com/SBEFix/$secdefFtpEnv/secdef.dat.gz"; then
	gunzip -k "$scratch/secdef.dat.gz"
	instruments=$(grep -c $'^35=d\x01' "$scratch/secdef.dat" || true)
	[[ "$instruments" -gt 10000 ]] || { echo "ERROR: secdef.dat looks wrong ($instruments definition lines)"; exit 1; }
	mv "$scratch/secdef.dat" "$configDir/secdef.dat"
	mv "$scratch/secdef.dat.gz" "$configDir/secdef.dat.gz"
	echo "  updated: secdef.dat ($instruments instruments, sha256 $(sha256sum "$configDir/secdef.dat.gz" | cut -c1-12)...)"
fi

# Step 4: config.xml — small, same mechanism for symmetry. The server does not read CME's XML: it
# is flattened into MDP3.json here, so the exchange's format is parsed once per download rather
# than at every start-up, and lives in one place if CME ever changes it.
echo "Checking channel config ($ftpEnv)..."
if fetchIfNewer "ftp://ftp.cmegroup.com/SBEFix/$ftpEnv/Configuration/config.xml" "$configDir/config.xml" "$scratch/config.xml" "sftp://sftpng.cmegroup.com/SBEFix/$ftpEnv/Configuration/config.xml"; then
	xmllint --noout "$scratch/config.xml"
	grep -q "<channel" "$scratch/config.xml" || { echo "ERROR: config.xml has no channels"; exit 1; }
	"$(dirname "$0")/mdp3-config.py" "$scratch/config.xml" "$scratch/MDP3.json"
	mv "$scratch/config.xml" "$configDir/config.xml"
	mv "$scratch/MDP3.json" "$configDir/MDP3.json"
	echo "  updated: config.xml (sha256 $(sha256sum "$configDir/config.xml" | cut -c1-12)...)"
fi

# Step 5: the trading session schedule — CME's week-ahead market states per security group, published
# on Sundays. Flattened into Schedule.json the same way: the server reads the JSON, never the .dat.
echo "Checking trading session schedule ($scheduleFtpEnv)..."
if fetchIfNewer "ftp://ftp.cmegroup.com/SBEFix/$scheduleFtpEnv/TradingSessionList.dat" "$configDir/TradingSessionList.dat" "$scratch/TradingSessionList.dat" "sftp://sftpng.cmegroup.com/SBEFix/$scheduleFtpEnv/TradingSessionList.dat"; then
	groups=$(grep -c $'^35=BJ\x01' "$scratch/TradingSessionList.dat" || true)
	[[ "$groups" -gt 100 ]] || { echo "ERROR: TradingSessionList.dat looks wrong ($groups schedule lines)"; exit 1; }
	"$(dirname "$0")/schedule-config.py" "$scratch/TradingSessionList.dat" "$scratch/Schedule.json" "$scheduleFtpEnv"
	mv "$scratch/TradingSessionList.dat" "$configDir/TradingSessionList.dat"
	mv "$scratch/Schedule.json" "$configDir/Schedule.json"
	echo "  updated: TradingSessionList.dat (sha256 $(sha256sum "$configDir/TradingSessionList.dat" | cut -c1-12)...)"
fi

# Step 6: the gateway configuration — every market segment's primary and backup addresses and the
# schema version each speaks, published daily on CME's SFTP site under its public configuration
# account. Flattened into MSGW.json: the order sessions take their addresses from it, never from the
# settings file. The SFTP site honours no time condition, so the file is fetched whole (16 KB) and compared.
echo "Checking gateway config ($msgwEnv)..."
source "$(dirname "$0")/cme-config-account.sh"
if ! curl -sS --fail --max-time 120 -k -u "$cmeConfigAccount" "sftp://sftpng.cmegroup.com/MSGW/$msgwEnv/Configuration/MSGW_Config.xml" -o "$scratch/MSGW_Config.xml"; then
	echo "ERROR: fetch failed: sftp://sftpng.cmegroup.com/MSGW/$msgwEnv/Configuration/MSGW_Config.xml"
	exit 1
fi
xmllint --noout "$scratch/MSGW_Config.xml"
[[ $(grep -c "<marketsegment" "$scratch/MSGW_Config.xml") -ge 20 ]] || { echo "ERROR: MSGW_Config.xml has too few market segments"; exit 1; }
if [[ -f "$configDir/MSGW_Config.xml" && -f "$configDir/MSGW.json" ]] && cmp -s "$scratch/MSGW_Config.xml" "$configDir/MSGW_Config.xml"; then
	echo "  unchanged on CME's side: MSGW_Config.xml"
else
	"$(dirname "$0")/msgw-config.py" "$scratch/MSGW_Config.xml" "$scratch/MSGW.json"
	mv "$scratch/MSGW_Config.xml" "$configDir/MSGW_Config.xml"
	mv "$scratch/MSGW.json" "$configDir/MSGW.json"
	echo "  updated: MSGW_Config.xml (sha256 $(sha256sum "$configDir/MSGW_Config.xml" | cut -c1-12)...)"
fi

# Step 7: the front months — which future of each product CME's Messaging Efficiency Program scores at
# full weight. From the Reference Data API, whose designations turn over with CME's business date at
# 16:00 Chicago, into the environment's Config root (not the week's directory: a roll moves them
# mid-week, and a daily run after 16:00 keeps them current). An environment without API credentials
# is skipped with a note; a refused or short answer fails the staging.
echo "Fetching front months ($environment)..."
"$(dirname "$0")/reference-data.py" "$environment" "/mnt/S/CME/$environment/Config/FrontMonths.json"

# Step 8: the week's product summary — one row per futures product in the week's security definitions, joined with the
# Reference Data API: identity, segment, channel, our core group, currency, contract size, tick, and a point value settled
# only where two of CME's sources agree. Into the week's directory beside the secdef it was built from.
echo "Writing product summary ($environment)..."
"$(dirname "$0")/products.py" "$environment" "$configDir/secdef.dat" "/mnt/S/CME/$environment/Config/MarketSegmentAllocations.json" "$configDir/Products.json"

echo "Done: $configDir"
