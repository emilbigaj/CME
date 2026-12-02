#!/usr/bin/env python3
# Turns CME's published trading session schedule into the settings file the server reads.
#
# CME publishes TradingSessionList.dat on Sundays: for every security group, the market states it
# passes through on each trade date of the week — pre-open, open, halt, close, not available — each
# with its start time. The server needs two views of that. The groups' own schedules answer when any
# instrument's market is open, since every instrument's definition names its group. Per market
# segment, the spans when any group on it is live say when the segment's gateway has a market to
# serve and a logon is worth making; outside them the segment is dead, its gateway may be down for
# maintenance, and a logon attempt is at best wasted and at worst counted against us. Both views are
# built here, once per download, rather than parsed out of the file at every start-up, and the
# exchange's format lives in one place: if CME changes the file, only this script changes.
#
# The file is a FIX TradingSessionList (35=BJ) per security group, fields separated by SOH (0x01):
#   1300 MarketSegmentID, 1151 SecurityGroup, 1227 ProductComplex, 580 NoDates, then per trade date
#   75 TradeDate, 386 NoTradingSessions, then per state 336 TradingSessionID, 341 TradSesStartTime
#   (UTC, YYYYMMDDHHMMSSmmmuuu) and, on a pre-open, 625 TradingSessionSubID (the no-cancel seconds).
# Field names are kept as CME names them. Times are written as the server's own timestamp text,
# "YYYY-MM-DD HH:MM:SS", still UTC. A group's states are written in time order, which the file does
# not promise. A group CME lists on no segment ("NONE") is written with MarketSegmentID 0. CME's test
# products — groups whose description names TEST or AutoCert+ — are listed with the rest but left out
# of the segments' live spans: nobody trades them, and a gateway up for them alone is no reason to log on.
#
# Usage: schedule-config.py <TradingSessionList.dat> <Schedule.json> [environment]

import datetime
import json
import os
import re
import sys

# CME's TradingSessionID codes. A segment is live while any of its groups is in one of the live
# states: a halted or post-close market is still served by its gateway, for cancels at the least.
LIVE_STATES = {21, 17, 2, 26}     # Pre-Open, Ready to Trade, Trading Halt, Post Close
DEAD_STATES = {4, 18}             # Close, Not available for trading


def IsTestGroup(group):
    """One of CME's test products: its description names TEST as a word ("TEST BITCOIN FUTURES", "INTERNAL TEST G10 FX Spots") or AutoCert+."""
    return re.search(r"\bTEST\b|AUTOCERT", group["ProductComplex"].upper()) is not None


def FormatTime(tradSesStartTime):
    """CME's YYYYMMDDHHMMSSmmmuuu, UTC, as the server's "YYYY-MM-DD HH:MM:SS[.ffffff]"."""
    text = f"{tradSesStartTime[0:4]}-{tradSesStartTime[4:6]}-{tradSesStartTime[6:8]} {tradSesStartTime[8:10]}:{tradSesStartTime[10:12]}:{tradSesStartTime[12:14]}"
    fraction = tradSesStartTime[14:20].ljust(6, "0")
    return text if fraction == "000000" else f"{text}.{fraction}"


def ReadSecurityGroup(line):
    """One security group's record: its identity, then its trade dates and each one's states in time order."""
    fields = [field.split("=", 1) for field in line.split("\x01") if "=" in field]
    group = {"MarketSegmentID": 0, "SecurityGroup": "", "ProductComplex": "", "TradeDates": []}
    tradeDate = None
    session = None
    for tag, value in fields:
        if tag == "1300":
            group["MarketSegmentID"] = int(value) if value.isdigit() else 0
        elif tag == "1151":
            group["SecurityGroup"] = value
        elif tag == "1227":
            group["ProductComplex"] = value
        elif tag == "75":
            tradeDate = {"TradeDate": f"{value[0:4]}-{value[4:6]}-{value[6:8]}", "TradingSessions": []}
            group["TradeDates"].append(tradeDate)
        elif tag == "336":
            session = {"TradingSessionID": int(value), "TradSesStartTime": "", "TradingSessionSubID": 0}
            tradeDate["TradingSessions"].append(session)
        elif tag == "341":
            session["TradSesStartTime"] = FormatTime(value)
        elif tag == "625":
            session["TradingSessionSubID"] = int(value)
    for tradeDate in group["TradeDates"]:
        if any(not session["TradSesStartTime"] for session in tradeDate["TradingSessions"]):
            raise SystemExit(f"ERROR: group {group['SecurityGroup']} has a state without a start time")
        tradeDate["TradingSessions"].sort(key=lambda session: session["TradSesStartTime"])
    return group


def LiveSpans(group, horizon):
    """The spans this group is live, from its states in time order: open at the first live state, close at the next dead one; a group still live at its last state runs to the file's horizon. A post-close straight after a close reopens the span: the gateway serves the group again."""
    spans = []
    start = None
    for tradeDate in group["TradeDates"]:
        for session in tradeDate["TradingSessions"]:
            state = session["TradingSessionID"]
            if state in LIVE_STATES and start is None:
                start = session["TradSesStartTime"]
            elif state in DEAD_STATES and start is not None:
                spans.append({"From": start, "To": session["TradSesStartTime"]})
                start = None
    if start is not None:
        spans.append({"From": start, "To": horizon})
    return spans


def MergeSpans(spans):
    """The union of spans: sorted, with every overlap or touch merged into one."""
    merged = []
    for span in sorted(spans, key=lambda span: span["From"]):
        if merged and span["From"] <= merged[-1]["To"]:
            merged[-1]["To"] = max(merged[-1]["To"], span["To"])
        else:
            merged.append(dict(span))
    return merged


def Convert(datFilePath, jsonFilePath, environment):
    # Step 1: Every group's record, in segment then group order.
    with open(datFilePath, "rb") as datFile:
        lines = [line.decode("latin1") for line in datFile.read().split(b"\n") if line.startswith(b"35=BJ")]
    groups = sorted((ReadSecurityGroup(line) for line in lines), key=lambda group: (group["MarketSegmentID"], group["SecurityGroup"]))
    if len(groups) < 100:
        raise SystemExit(f"ERROR: {datFilePath} has only {len(groups)} security groups")

    # Step 2: Per segment, the union of its groups' live spans, the test products left out. The horizon is the last time the file knows.
    horizon = max(session["TradSesStartTime"] for group in groups for tradeDate in group["TradeDates"] for session in tradeDate["TradingSessions"])
    segments = {}
    for group in groups:
        segments.setdefault(group["MarketSegmentID"], [])
        if not IsTestGroup(group):
            segments[group["MarketSegmentID"]].extend(LiveSpans(group, horizon))
    marketSegments = [{"MarketSegmentID": segmentId, "Live": MergeSpans(spans)} for segmentId, spans in sorted(segments.items())]

    # Step 3: Write it, stamped with CME's own modification time of the file (the download keeps it).
    updated = datetime.datetime.fromtimestamp(os.path.getmtime(datFilePath), datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    document = {"Environment": environment, "Updated": updated, "SecurityGroups": groups, "MarketSegments": marketSegments}
    with open(jsonFilePath, "w") as jsonFile:
        json.dump(document, jsonFile, indent=3)
        jsonFile.write("\n")

    sessions = sum(len(tradeDate["TradingSessions"]) for group in groups for tradeDate in group["TradeDates"])
    testGroups = sum(1 for group in groups if IsTestGroup(group))
    print(f"  converted: {len(groups)} security groups ({testGroups} test products) on {len(marketSegments)} market segments, {sessions} states, horizon {horizon} UTC -> {jsonFilePath}")


if __name__ == "__main__":
    if len(sys.argv) not in (3, 4):
        raise SystemExit("usage: schedule-config.py <TradingSessionList.dat> <Schedule.json> [environment]")
    Convert(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) == 4 else "")
