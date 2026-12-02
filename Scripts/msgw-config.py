#!/usr/bin/env python3
# Turns CME's published gateway configuration into the settings file the order sessions read.
#
# CME publishes MSGW_Config.xml daily: every market segment it runs, with the primary and backup
# addresses of its Market Segment Gateway, the disaster-recovery pair, and the iLink schema version
# each direction speaks — one version, or several separated by commas on a gateway that accepts
# more than one, written here as a list either way. Every firm dials the same addresses; what is
# ours is the session id, the keys and the port. So the addresses are taken from here and never typed into the settings file,
# which keeps one source for where a segment's gateway is. Flattened once per download, with CME's
# tag names kept, so if CME changes the file only this script changes.
#
# Usage: msgw-config.py <MSGW_Config.xml> <MSGW.json>

import json
import sys
import xml.etree.ElementTree as ElementTree


def ReadMarketSegment(element):
    """One market segment: its identity, its gateway addresses, and the schema version each direction speaks."""
    def Text(name):
        child = element.find(name)
        return child.text.strip() if child is not None and child.text else ""

    def Versions(name):
        return [int(version) for version in Text(name).split(",") if version.strip()]

    return {
        "MarketSegmentID": int(element.get("id", "0")),
        "Label": element.get("label", ""),
        "Protocol": Text("protocol"),
        "PrimaryHostIp": Text("primary-host-ip"),
        "BackupHostIp": Text("backup-host-ip"),
        "DrPrimaryHostIp": Text("dr-primary-host-ip"),
        "DrBackupHostIp": Text("dr-backup-host-ip"),
        "ToCMESchemaVersion": Versions("ToCMESchemaVersion"),
        "FromCMESchemaVersion": Versions("FromCMESchemaVersion"),
    }


def Convert(xmlFilePath, jsonFilePath):
    root = ElementTree.parse(xmlFilePath).getroot()
    marketSegments = sorted((ReadMarketSegment(element) for element in root.iter("marketsegment")), key=lambda segment: segment["MarketSegmentID"])
    if len(marketSegments) < 20:
        raise SystemExit(f"ERROR: {xmlFilePath} has only {len(marketSegments)} market segments")
    for segment in marketSegments:
        if not segment["PrimaryHostIp"] or not segment["BackupHostIp"]:
            raise SystemExit(f"ERROR: market segment {segment['MarketSegmentID']} has no gateway addresses")

    document = {
        # Kept so a stale file is obvious: CME stamps both onto the configuration it publishes.
        "Environment": root.get("environment", ""),
        "Updated": root.get("updated", ""),
        "MarketSegments": marketSegments,
    }
    with open(jsonFilePath, "w") as jsonFile:
        json.dump(document, jsonFile, indent=3)
        jsonFile.write("\n")

    print(f"  converted: {len(marketSegments)} market segments, schema versions {sorted({version for segment in marketSegments for version in segment['ToCMESchemaVersion']})} -> {jsonFilePath}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: msgw-config.py <MSGW_Config.xml> <MSGW.json>")
    Convert(sys.argv[1], sys.argv[2])
