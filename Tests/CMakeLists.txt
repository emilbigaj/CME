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
target_link_libraries(ILink3Gateway PRIVATE ILink3Lib onload_zf)   # either transport: kernel sockets or TCPDirect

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

# The exact price-to-tick conversion, fixed cases plus a sweep of a security-definition file.
add_executable(TickDivisionTests "TickDivisionTests.cpp")
target_link_libraries(TickDivisionTests PRIVATE SchemaLib)

add_executable(LookupBench "LookupBenchTests.cpp")

# The queue tracker against the rapid-repricing sequences that broke it in production, offline.
add_executable(QueueTrackerTests "QueueTrackerTests.cpp")
target_link_libraries(QueueTrackerTests PRIVATE Mdp3Lib)

# The queue tracker on a recording of the real feed through the real packet path, checked against an independent order-level book built off the wire bytes.
add_executable(QueueReplay "QueueReplayTests.cpp")
target_link_libraries(QueueReplay PRIVATE Mdp3Lib SecDefLib)

# The book builder on a recording of the real feed through the real packet path, checked at every event end against an independent positional market-by-price book built off the wire bytes.
add_executable(BookReplay "BookReplayTests.cpp")
target_link_libraries(BookReplay PRIVATE Mdp3Lib SecDefLib)

# The order table's translation of CME's order states into market-by-order events, offline.
add_executable(OrderTableTests "OrderTableTests.cpp")
target_link_libraries(OrderTableTests PRIVATE Mdp3Lib)

# The book builder's seeding of an instrument's orders from the order-book snapshot feed, on hand-built packets: the photo's packet against the table's start and the live feed, its chunks in order, live changes and removals newer than the photo.
add_executable(OrderSeedTests "OrderSeedTests.cpp")
target_link_libraries(OrderSeedTests PRIVATE Mdp3Lib)

# The order-built books between the book builder and the server, on hand-built packets: the venue's book until the orders are seeded and agree, the server's copy kept equal to the order-built book through trades and refills, falling back and starting over on a disagreement, staying on the venue's book after three.
add_executable(OrderBuiltBooksTests "OrderBuiltBooksTests.cpp")
target_link_libraries(OrderBuiltBooksTests PRIVATE Mdp3Lib)

# The order-built books on a recording of the real feed: the server's copy checked equal to the order-built book after every batch, the switches, disagreements and restarts counted, and what building from orders costs per packet.
add_executable(MarketByOrderReplay "MarketByOrderReplayTests.cpp")
target_link_libraries(MarketByOrderReplay PRIVATE Mdp3Lib)

# Machine: the server's startup check of a port's hardware clock against the system clock, by hand.
add_executable(AdapterClock "AdapterClockTests.cpp")
target_link_libraries(AdapterClock PRIVATE ILink3Lib)

# The week's party registration store: its checks, and showing or seeding an environment's stored registration.
add_executable(PartyRegistration "PartyRegistrationTests.cpp")
target_link_libraries(PartyRegistration PRIVATE ILink3Lib)

# Machine: one TCP handshake to every configured gateway address, reported as open / refused / no answer; no session message is sent.
add_executable(MsgwStatus "MsgwStatusTests.cpp")
target_link_libraries(MsgwStatus PRIVATE ServerLib)

# The A/B feed arbitrator offline: twins dropped, and the channel numbering from 1 again delivered rather than dropped as old.
add_executable(FeedArbitratorTests "FeedArbitratorTests.cpp")
target_link_libraries(FeedArbitratorTests PRIVATE Mdp3Lib)

# The week's trading schedule as staged: every segment's live spans and dead gaps in Chicago time, or one segment's, group's or instrument's states; and checks that the file's per-segment spans are the union of its groups' states.
add_executable(ScheduleTests "ScheduleTests.cpp")
target_link_libraries(ScheduleTests PRIVATE ServerLib)

# CME's gateway configuration as staged and the settings that take their addresses from it: every segment addressed, every served one on our schema version.
add_executable(MsgwConfigTests "MsgwConfigTests.cpp")
target_link_libraries(MsgwConfigTests PRIVATE ServerLib)

# The gateway's connection policy offline, through a scripted connection: the pace, the one backup probe per outage, a forgotten session negotiated afresh, the port closure and identity refusals ending attempts.
add_executable(GatewayPolicyTests "GatewayPolicyTests.cpp")
target_link_libraries(GatewayPolicyTests PRIVATE ILink3Lib)

# The gateway's helpers on their own, with no connection at all: the connection policy's decisions outcome by outcome, the keep-alive clock, the sent-request ring, and the inbound stream's ordering and retransmit windows.
add_executable(GatewayHelperTests "GatewayHelperTests.cpp")
target_link_libraries(GatewayHelperTests PRIVATE ILink3Lib)

# The previous session's stream recovered live on New Release: an order's reports published under a session the venue then forgets, replayed under the new id before anything of it.
add_executable(PreviousSessionTests "PreviousSessionTests.cpp")
target_link_libraries(PreviousSessionTests PRIVATE ILink3Lib SecDefLib)
target_include_directories(PreviousSessionTests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../Cert)

# The session store's tmpfs page and disk mirror, offline: restart keeps the page, a reboot seeds from the mirror.
add_executable(SessionStoreTests "SessionStoreTests.cpp")
target_link_libraries(SessionStoreTests PRIVATE ILink3Lib)

# CME's front months as staged against the week's security definitions: what the catalog commit flags, and one front month per named product.
add_executable(FrontMonthsTests "FrontMonthsTests.cpp")
target_link_libraries(FrontMonthsTests PRIVATE ServerLib)

add_executable(TransmitStampTests "TransmitStampTests.cpp")
target_link_libraries(TransmitStampTests PRIVATE ILink3Lib)

# The book builder's trading-status and crossed-book rules on hand-built packets: crossed pre-open books publish, a crossed open book resyncs, and a snapshot's status is refused unless it reflects the channel packet of the status applied or a later one.
add_executable(BookStatusTests "BookStatusTests.cpp")
target_link_libraries(BookStatusTests PRIVATE Mdp3Lib)

# The book builder's trades on hand-built packets: one trade per instrument and aggressor with one level per price, the book moved ahead of its book message, implied fills restated, busted trades skipped.
add_executable(BookTradeTests "BookTradeTests.cpp")
target_link_libraries(BookTradeTests PRIVATE Mdp3Lib)

# The start-up exchange-rate step live against its download source, into one environment's server directory, and the currencies the header builder stamps from the security definitions.
add_executable(ExchangeRatesTests "ExchangeRatesTests.cpp")
target_link_libraries(ExchangeRatesTests PRIVATE ServerLib)
