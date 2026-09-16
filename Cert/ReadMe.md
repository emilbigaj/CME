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
