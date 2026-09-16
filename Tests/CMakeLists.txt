# All CME test programs live here, one executable per source, each linking the libraries it
# exercises. This folder is added after the library modules so their targets are in scope.

# FIXP logon signer known-answer tests (HMAC-SHA256, base64url, CME canonical samples). Offline.
add_executable(HmacTests "HmacTests.cpp")
target_link_libraries(HmacTests PRIVATE ILink3Lib)

# Live FIXP logon smoke test against a real gateway (Negotiate + Establish; cannot trade).
add_executable(ILink3Logon "LogonTests.cpp")
target_link_libraries(ILink3Logon PRIVATE ILink3Lib)

# Live gateway test: log in and prove the keep-alive holds the session open (cannot trade).
add_executable(ILink3Gateway "GatewayTests.cpp")
target_link_libraries(ILink3Gateway PRIVATE ILink3Lib)

# Live order test: look an instrument up in the secdef, send a resting NewOrderSingle on its
# segment, and decode CME's execution-report reply.
add_executable(ILink3Order "OrderTests.cpp")
target_link_libraries(ILink3Order PRIVATE ILink3Lib SecDefLib)

# Offline: hexdump an encoded PartyDetailsDefinitionRequest to verify group framing.
add_executable(ILink3DumpParty "DumpPartyDetails.cpp")
target_link_libraries(ILink3DumpParty PRIVATE ILink3Lib)

# Offline: load a secdef file, report future/spread counts, list a product's front contracts.
add_executable(SecDefTests "SecDefTests.cpp")
target_link_libraries(SecDefTests PRIVATE SecDefLib)

# Live: feed the InstrumentRouter a server order intent; it sends an iLink3 order and reconciles.
add_executable(ILink3Router "RouterTests.cpp")
target_link_libraries(ILink3Router PRIVATE ILink3Lib SecDefLib)

# Offline: feed the InstrumentRouter a synthetic spread trade; check the spread state and two leg fills.
add_executable(RouterSpreadTests "RouterSpreadTests.cpp")
target_link_libraries(RouterSpreadTests PRIVATE ILink3Lib)

# Offline: the working-order reconcile's wire layer — the mass-status request's absent filters and
# the client order id round trip its answer is matched by.
add_executable(MassStatusTests "MassStatusTests.cpp")
target_link_libraries(MassStatusTests PRIVATE ILink3Lib)

# Live: the whole trading-server seam — strategy wire protocol in, iLink3 out, states back.
add_executable(CmeServerTests "ServerTests.cpp")
target_link_libraries(CmeServerTests PRIVATE ServerLib)

# Live: market-data connectivity probe — join a channel's multicast feeds and report arrivals.
add_executable(Mdp3Probe "Mdp3ProbeTests.cpp")
target_link_libraries(Mdp3Probe PRIVATE Mdp3Lib ILink3Lib)

# Live: decode a market-data feed — walk packets, print messages, tally kinds and gaps.
add_executable(Mdp3Dump "Mdp3DumpTests.cpp")
target_link_libraries(Mdp3Dump PRIVATE Mdp3Lib)

# Live: one instrument's book — feed -> walker -> book builder -> market-by-price, top printed.
add_executable(Mdp3Book "Mdp3BookTests.cpp")
target_link_libraries(Mdp3Book PRIVATE Mdp3Lib SecDefLib)

# Live: write a security-definition file from channels' Instrument Replay feeds, in CME's own
# secdef.dat shape — the Certification environment publishes no file of its own.
add_executable(Mdp3SecDef "Mdp3SecDefTests.cpp")
target_link_libraries(Mdp3SecDef PRIVATE Mdp3Lib)

# Machine: kernel-bypass runtime check — initialize TCPDirect and allocate a stack on a
# Solarflare interface (exercises the driver and license; no traffic).
add_executable(ZfProbe "ZfProbeTests.cpp")
target_link_libraries(ZfProbe PRIVATE onload_zf)

# Live: kernel-bypass TCP connect to a real address — reports established / refused / timeout.
add_executable(ZfTcp "ZfConnectionTests.cpp")
target_link_libraries(ZfTcp PRIVATE ILink3Lib onload_zf)

# Live: kernel-bypass market-data receive — join an incremental feed through the Solarflare
# adapter and report arrivals and sequence continuity.
add_executable(EfViProbe "EfViProbeTests.cpp")
target_link_libraries(EfViProbe PRIVATE Mdp3Lib ciul1)

# Live: redundant-feed arbitration — A and B each on their own Solarflare port, both by
# kernel bypass, the merged stream checked for continuity.
add_executable(Mdp3Arb "Mdp3ArbTests.cpp")
target_link_libraries(Mdp3Arb PRIVATE Mdp3Lib ciul1)

# Live: pipeline hand-off latency — adapter arrival stamp to tick hand-off through the full
# production receive path, distributions printed per span.
add_executable(Mdp3Latency "Mdp3LatencyTests.cpp")
target_link_libraries(Mdp3Latency PRIVATE Mdp3Lib SecDefLib ciul1)

# Offline: the audit trail's rendering of recorded wire-log lines — message type codes, CME's
# value codes, prices, timestamps, order flows, and the mass action report's decomposition.
add_executable(AuditTrailTests "AuditTrailTests.cpp")
target_link_libraries(AuditTrailTests PRIVATE AuditTrailLib)

add_executable(LookupBench "LookupBenchTests.cpp")
