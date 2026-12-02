# AutoCert+ iLink 3 certification runbook

Certifying **CelerityMarkets 1.0** (tags 1603/1604/1605 = CelerityMarkets / 1.0 / Celerity) for
**303 Proprietary Trading LLC**, suite *iLink 3.x*, Sendercomp *MCDBRO-Future&Options-iLink-MSGW*.
Tests run against the **Cert** environment: session MCD, firm BRO, AutoCert segment **99**
(69.50.112.199:44278, backup .205), settings `/mnt/S/CME/Cert/Config/ILink3.json`.

Portal: CME Customer Center → AutoCert+. Manual: `../ACP-iLink-User-Manual.pdf`.

## Proven so far

- 2026-08-24: `ILink3Logon` against segment 99 — Negotiate accepted, Establish acked.
  Credentials, HMAC, firm/session ids, and the network path all work.
- Interview complete. Scope: limit orders only; Day + FAK; pre-registered parties (Service
  Gateway seg 12); same-UUID mid-week and failover binding; sequence gap fill on Not Applied;
  IFM on replaces; segment-scoped mass cancel and mass status; spreads yes; semi-automated
  (manual + algo tagging); no options, GTD, UDS, cross, RFQ, mass quote, give-up.

## How a test runs

1. In AutoCert+ pick the test row → Test Case tab. Lock a contract if it asks (Contracts
   drop-down). **START TEST** (never click it twice).
2. Drive our side to produce the scripted message sequence (drivers below). The scoring
   engine advances step by step; some steps ask Yes/No about what our system processed —
   answer from the driver's console output and the wire log.
3. Wire logs land under the CmeLogger directory printed at driver startup — evidence for
   every Yes we click.

## Drivers

Build: `cmake --build build/alma-linux-10-debug --target <name>`; all read the Cert settings file.

| Driver | Usage | Drives |
|---|---|---|
| ILink3Logon | `ILink3Logon <settings> [seg=99] [primary\|secondary]` | Negotiate + Establish handshake, fresh UUID each run |
| ILink3Gateway | `ILink3Gateway <settings> [seg=99] [seconds=20]` | full serving loop: keep-alives, Sequence answers, dispatch |
| ILink3Order | `ILink3Order <settings> <secdef.dat> <securityId>` | direct order lifecycle on one instrument |
| ILink3Router | `ILink3Router <settings> <secdef.dat> <securityId>` | order lifecycle through the router (requests, reconcile) |

Settings: `/mnt/S/CME/Cert/Config/ILink3.json`.
Secdef: the staged weekly file, e.g. `/mnt/S/CME/Cert/Config/2026-08-23/secdef.dat`
(the Cert secdef is CME's shared NRCert universe; segment 99 carries ~1900 outright
futures and ~150 calendar spreads for the tests). When AutoCert locks a contract,
find its SecurityID by symbol:

    grep -a $'\x0155=<SYMBOL>\x01' <secdef.dat> | tr '\x01' '\n' | grep '^48='

## Test case → program map

Every mandatory test is one program in this folder (build target = file name). Usage is
uniform: `<program> [settings.json] [seg=99] [waitSeconds=15] [lockedInstrument]` — order
tests need the portal-locked instrument (exchange symbol or SecurityID) as the 4th argument.
Click START TEST, then run the program; answer the portal's Yes/No steps from its console.

| AutoCert test | Program |
|---|---|
| Primary Gateway Connection Enforcement | **PASSED 2026-08-24** — PrimaryGatewayConnectionEnforcement |
| Beginning of Week Logon | **PASSED 2026-08-24** — BeginningOfWeekLogon |
| Mid week Connection (Binding without Initialization) | MidWeekConnectionBindingWithoutInitialization |
| Mid Week Key Rotation (MSGW) | BeginningOfWeekLogon twice: once with the key-1 settings, once with a key-2 settings file (its close covers the Terminate exchange). Needs the second API key |
| Re-Setting UUID | ReSettingUuid |
| Verify Sequence Warning KeepAliveInterval Lapsing | VerifySequenceKeepAliveLapsing |
| Processing Message Gaps of More than 2500 Messages | ProcessingMessageGapsOver2500 |
| Receiving and Processing Multiple Gaps | ReceivingAndProcessingMultipleGaps |
| Bi-Directional Gap Scenario (Sequence Gap Fill) | BiDirectionalGapSequenceGapFill |
| Process real-time messages during a Resend Response | ProcessRealTimeDuringResend |
| Process real-time messages for FAK during a Resend Response | ProcessRealTimeFakDuringResend |
| Outright Complete Order Test | OutrightCompleteOrderTest |
| Spread Complete Order Test | SpreadCompleteOrderTest — first live look at the spread fill shape |
| FAK Order Test | FakOrderTest |
| Multiple Cancel Replace | MultipleCancelReplace |
| Cancel Replace with IFM | CancelReplaceWithIfm |
| Manual Order Indicator for Semi Automated System | ManualOrderIndicator |
| Processing Rejects Test | ProcessingRejects |
| iLink Order Mass Action Request by Market Segment ID | OrderMassActionBySegment |
| Support MOSR functionality for a particular market segment | MassOrderStatusBySegment |
| Pre-registration of administrative information in Service Gateway | PartyPreRegistration |
| MSGW failover from primary to backup (Binding without Initialization) | MsgwFailoverBindingWithoutInitialization — **window-bound**: run only in a New Release Weekly Failover Testing Window |
| Order Cancel Replace without OrderID | OrderCancelReplaceWithoutOrderId |
| Order Cancel without OrderID | OrderCancelWithoutOrderId |
| Session Queue for Single Split Message (4 optional rows) | **skipped** — SplitMsg reassembly never needed; mass-quote and on-demand variants do not apply |

Shared plumbing: CertProgram.hpp (argument/logger shell), CertOrders.hpp (instrument lookup
and resting price, party pre-registration, evidence printer, poll windows, the shared
gap-and-recovery scenario). Everything drives the production MarketSegmentGateway.

## Still to organise

- [ ] Second API key for session MCD (Customer Center) — blocks Mid Week Key Rotation only.
- [x] Cert weekly staging — done 2026-08-24 (934001 instruments, 4043 on segment 99).
- [x] All 28 rows captured and mapped (24 mandatory, 4 optional skipped).
- [ ] Failover certification: separate, during a New Release Weekly Failover Testing Window
      (schedule linked from the interview's red note).
- [ ] Optional, not needed to start: full CmeServer on Cert (CmeServer.json + allocations
      migration to ChannelIds schema + Cert channel map) — only if we want GUI-driven tests.

## Audit trail suite (AutoCert+ purpose "Audit Trail for iLink 3 CSV", application system CelerityAT 1.0)

What the portal actually does (found 2026-09-17, against the manual `../autocert-audit-trail-ilink3.pdf`):
the validator is file-only; it knows contracts by **exchange symbol** (a SecurityID, the wiki's tag 48,
is "Invalid instrument"); it accepts only the message types of the checked functionalities, so a
reject row (8--8, j) anywhere fails the upload; and its contract reference is the **Cert** universe
(ESZ6 from New Release was invalid, 0DEH5 valid). So the flows run on **Cert segment 99**, where
there is no self-match prevention and cancel-on-disconnect is on: each program rests two sells of 1
a tick apart as its own liquidity, then takes them — more than the first level's size for a partial
fill that rests (New Order) or is killed (FAK), one order through both levels for partial-then-full
(spread) — or rests one tick off them (modification, mass cancel), and pulls its leftovers with a
session-scoped mass cancel before closing. On New Release the same programs read the live top of
book instead (firm-level self-match prevention there cancels our own crosses, and a curve band
rejects prices off the market). Each run renders the day's audit trail from the wire logs to
`<environment>/AuditTrail/<date>.csv`, contracts by symbol from the newest staged secdef, and
prints the path. Upload a copy without reject rows, then START TEST (the button appears once a
file is loaded). One failed test means all must be retaken, with a newly named file.

    B=build/alma-linux-10-debug/Cert; C=/mnt/S/CME/Cert/Config/ILink3.json
    $B/AuditTrailPartyDetails      $C 99 0
    $B/AuditTrailNewOrder          $C 99 0 0DEH5
    $B/AuditTrailFillAndKill       $C 99 0 0DEH5
    $B/AuditTrailOrderModification $C 99 0 0DEH5
    $B/AuditTrailMassOrderCancel   $C 99 0 0DEH5
    $B/AuditTrailSpreadOrder       $C 99 0 26531

| Audit trail test | Program | Flow |
|---|---|---|
| New Order | AuditTrailNewOrder | own sells rest; buy 6 at the first: D, 8--0, 8--1, F, 8--4 |
| Order on spread instruments | AuditTrailSpreadOrder | own sells rest; buy 2 through both: D, 8--0, 8--1 spread + legs, 8--2 spread + legs |
| Fill and Kill Orders | AuditTrailFillAndKill | own sells rest; FAK buy 6: D (qualifier 3), 8--0, 8--1, 8--C |
| Order Modification Request | AuditTrailOrderModification | rest a tick off the top: D, 8--0, G, 8--5, G, 8--5 |
| Mass Order Cancel | AuditTrailMassOrderCancel | two resting: D, D, 8--0, 8--0, CA--9, BZ--9 per cancelled order |
| Party Details Definition Request | AuditTrailPartyDetails | CX on the Service Gateway |

Part one passed on September 17, 2026. **Part two is the production sample**: within 10 days of the
first production business message, email `audittrail@cmegroup.com` one continuous CSV for one iLink
session covering one trade date, timestamps sequential in UTC, with the CX registration its messages
reference (sent on the Service Gateway, possibly on an earlier day), rejects kept, nothing in
scientific notation. An iLink session is the Session ID, which logs on to every market segment
gateway separately (each connection its own UUID and sequence stream), so `all` renders the whole
session and a segment list narrows it to those connections. The trade date runs 17:00 Chicago the
day before to 17:00 Chicago on the date, read across both UTC log files; rows are ordered by the
Sending Timestamps column they show (CME's send clock for what we received), so a reply that
overtook our own send by its stamp does not break the sequence.

    build/alma-linux-10-debug/AuditTrail/AuditTrail /mnt/S/CME/Production/Config/ILink3.json 2026-09-25 /mnt/S/CME/Production/AuditTrail/2026-09-25.csv - all
