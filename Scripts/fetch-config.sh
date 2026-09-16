#!/usr/bin/env bash
# Refresh one environment's staged CME data files in /mnt/S/CME/<Environment>/Config:
#   secdef.dat  : the instrument universe (price bands and reference prices change DAILY
#                 after settlement — a stale file misprices band-anchored orders)
#   config.xml  : the market-data channel map (multicast groups and ports; changes rarely),
#                 flattened into the MDP3.json the server actually reads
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
	NewRelease) ftpEnv="NRCert";     secdefFtpEnv="NRCert" ;;
	Cert)       ftpEnv="Cert";       secdefFtpEnv="NRCert" ;;
	Production) ftpEnv="Production"; secdefFtpEnv="Production" ;;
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
# leaves the download (stamped with CME's modification time) at the given path.
# fetchIfNewer <url> <referenceFile> <downloadTo> -> returns 0 if a new file was downloaded
fetchIfNewer()
{
	local url="$1" reference="$2" downloadTo="$3"
	local timeCondition=()
	[[ -f "$reference" ]] && timeCondition=(-z "$reference")

	# A failed transfer must abort loudly — with -z, "not modified" is exit 0 and an empty file,
	# so any nonzero exit is a real error (missing file, network), not a skipped download.
	if ! curl -sS --fail --max-time 600 -R "${timeCondition[@]}" "$url" -o "$downloadTo"; then
		echo "ERROR: fetch failed: $url"
		exit 1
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
if fetchIfNewer "ftp://ftp.cmegroup.com/SBEFix/$secdefFtpEnv/secdef.dat.gz" "$configDir/secdef.dat.gz" "$scratch/secdef.dat.gz"; then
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
if fetchIfNewer "ftp://ftp.cmegroup.com/SBEFix/$ftpEnv/Configuration/config.xml" "$configDir/config.xml" "$scratch/config.xml"; then
	xmllint --noout "$scratch/config.xml"
	grep -q "<channel" "$scratch/config.xml" || { echo "ERROR: config.xml has no channels"; exit 1; }
	"$(dirname "$0")/mdp3-config.py" "$scratch/config.xml" "$scratch/MDP3.json"
	mv "$scratch/config.xml" "$configDir/config.xml"
	mv "$scratch/MDP3.json" "$configDir/MDP3.json"
	echo "  updated: config.xml (sha256 $(sha256sum "$configDir/config.xml" | cut -c1-12)...)"
fi

echo "Done: $configDir"
