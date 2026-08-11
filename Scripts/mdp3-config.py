#!/usr/bin/env python3
# Turns CME's published market-data channel configuration into the settings file the server reads.
#
# CME publishes config.xml: every channel it runs, the products each carries, and the feeds each
# publishes. The server needs a small part of that — where to join a channel's incremental and
# snapshot feeds — so the shape is flattened here, once per download, rather than parsed out of
# half a megabyte of XML every start-up. Doing it here also keeps the exchange's format in one
# place: if CME changes the XML, only this script changes.
#
# Usage: mdp3-config.py <config.xml> <MDP3.json>

import json
import sys
import xml.etree.ElementTree as ElementTree


def ReadFeed(element):
    """One feed of a channel: how to reach it, tagged by CME's own type code."""
    def Text(name):
        child = element.find(name)
        return child.text.strip() if child is not None and child.text else ""

    feed = Text("feed")
    typeElement = element.find("type")
    return {
        "Id": element.get("id", ""),
        # I incremental, S snapshot, N instrument replay, H historical replay (TCP).
        "FeedType": typeElement.get("feed-type", "") if typeElement is not None else "",
        "Type": typeElement.text.strip() if typeElement is not None and typeElement.text else "",
        "Feed": feed if feed else "A",
        "Protocol": Text("protocol"),
        "Ip": Text("ip"),          # the multicast group; empty for the TCP services
        "HostIp": Text("host-ip"),
        "Port": int(Text("port") or 0),
    }


def ReadChannel(element):
    """One channel: its identity, the products it carries, and its feeds."""
    return {
        "ChannelId": int(element.get("id", "0")),
        "Label": element.get("label", ""),
        "Products": [product.get("code", "") for product in element.iter("product")],
        "Feeds": [ReadFeed(connection) for connection in element.iter("connection")],
    }


def Convert(xmlFilePath, jsonFilePath):
    root = ElementTree.parse(xmlFilePath).getroot()
    channels = [ReadChannel(channel) for channel in root.iter("channel")]
    if not channels:
        raise SystemExit(f"ERROR: {xmlFilePath} has no channels")

    document = {
        # Kept so a stale file is obvious: CME stamps both onto the configuration it publishes.
        "Environment": root.get("environment", ""),
        "Updated": root.get("updated", ""),
        "Channels": channels,
    }
    with open(jsonFilePath, "w") as jsonFile:
        json.dump(document, jsonFile, indent=3)
        jsonFile.write("\n")

    feeds = sum(len(channel["Feeds"]) for channel in channels)
    print(f"  converted: {len(channels)} channels, {feeds} feeds -> {jsonFilePath}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: mdp3-config.py <config.xml> <MDP3.json>")
    Convert(sys.argv[1], sys.argv[2])
