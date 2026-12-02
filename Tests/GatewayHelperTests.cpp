// Offline test of the gateway's helpers on their own, with no connection at all. The connection
// policy is driven outcome by outcome on a test clock — refusals, silence, CME's codes, bindings,
// drops — and asked what it decides for the next attempt; the keep-alive clock is asked what is due
// at each moment; the sent-request ring is asked what rode a number; the inbound stream is walked
// through a gap, a grant, held frames and the batch limit. What the scripted-connection suite checks
// through a whole gateway, this checks at the seam each helper exposes.
//
//   GatewayHelperTests   (no arguments)

#include "ConnectionPolicy.hpp"
#include "InboundStream.hpp"
#include "KeepAliveClock.hpp"
#include "SentRequestRing.hpp"

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

namespace
{
	int g_failures = 0;

	// Report one comparison; a mismatch fails the run.
	template <typename A, typename B>
	void Check(const std::string& what, const A& actual, const B& expected)
	{
		if (actual == static_cast<A>(expected))
			std::cout << "  ok:   " << what << " = " << actual << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << actual << " (expected " << expected << ")\n";
			++g_failures;
		}
	}

	// The test clock: seconds after a fixed moment well past zero, since zero means "unset" to the policy.
	const Tools::Timestamp Base{int64_t{1'700'000'000} * 1'000'000'000};
	Tools::Timestamp At(int64_t seconds) { return Base + Tools::Duration::FromSeconds(seconds); }
	int64_t SecondsOf(Tools::Timestamp timestamp) { return (timestamp - Base).TotalNanoseconds / 1'000'000'000; }

	int Address(ILink3::GatewayAddress gatewayAddress) { return static_cast<int>(gatewayAddress); }
	constexpr int Primary = static_cast<int>(ILink3::GatewayAddress::Primary);
	constexpr int Backup = static_cast<int>(ILink3::GatewayAddress::Backup);

	// Bind a fresh policy on the primary at `at`: the precondition for any probe of the other address.
	ILink3::ConnectionPolicy Bound(int64_t at)
	{
		ILink3::ConnectionPolicy policy(ILink3::GatewayAddress::Primary);
		policy.BeginAttempt(At(at), true);
		policy.OnBound();
		return policy;
	}

	// One attempt the primary leaves unanswered, at `at`.
	void Unanswered(ILink3::ConnectionPolicy& policy, int64_t at)
	{
		policy.BeginAttempt(At(at), true);
		policy.OnNoAnswer(At(at));
	}
}

int main()
{
	using ILink3::ConnectionPolicy;
	// The start of the n-th unanswered attempt in a row, the first at second 0: the policy's own pauses, summed.
	const auto nth = [](int64_t attempt) { int64_t start = 0; for (uint32_t made = 1; made < attempt; ++made) start += ConnectionPolicy::PauseAfter(made); return start; };

	// Step 1: The pace: an unanswered attempt is followed by the next no sooner than the pause, timed from the attempt's start, not from when it was given up on; the pause grows with each unanswered attempt in a row, the last repeating, and a binding starts it over.
	std::cout << "Connection policy, the pace:\n";
	{
		ConnectionPolicy policy(ILink3::GatewayAddress::Primary);
		Check("a fresh policy may attempt", policy.MayAttempt(At(0)), true);
		Check("the first attempt is no probe", policy.BeginAttempt(At(100), true), false);
		Check("on the primary", Address(policy.CurrentAddress()), Primary);
		policy.OnNoAnswer(At(103));
		Check("the pause after the first unanswered attempt", policy.LastPauseSeconds(), int64_t{5});
		Check("next attempt a pause after the start", SecondsOf(policy.NextAttemptAt()), int64_t{105});
		Check("not before", policy.MayAttempt(At(104)), false);
		Check("from then", policy.MayAttempt(At(105)), true);
		const std::vector<int64_t> expectedPauses{15, 45, 45, 45};
		int64_t at = 105;
		for (size_t unanswered = 0; unanswered < expectedPauses.size(); ++unanswered)
		{
			policy.BeginAttempt(At(at), true);
			policy.OnNoAnswer(At(at));
			Check("the pause after unanswered attempt " + std::to_string(unanswered + 2), policy.LastPauseSeconds(), expectedPauses[unanswered]);
			at += expectedPauses[unanswered];
			Check("next attempt from the attempt's start", SecondsOf(policy.NextAttemptAt()), at);
		}
		policy.BeginAttempt(At(at), true);
		policy.OnBound();
		policy.OnDropped(At(at + 100));
		policy.BeginAttempt(At(at + 105), true);
		policy.OnNoAnswer(At(at + 105));
		Check("a binding starts the growth over", policy.LastPauseSeconds(), int64_t{5});
	}

	// Step 2: No probe before a binding, however often the primary fails: a backup logon before the primary is refused with 27 and counted against us.
	std::cout << "Connection policy, no probe before a binding:\n";
	{
		ConnectionPolicy policy(ILink3::GatewayAddress::Primary);
		for (int64_t attempt = 1; attempt <= 6; ++attempt)
			Unanswered(policy, nth(attempt));
		Check("failures counted", policy.PrimaryFailures(), uint32_t{6});
		Check("still no probe", policy.BeginAttempt(At(nth(7)), true), false);
		Check("on the primary", Address(policy.CurrentAddress()), Primary);
	}

	// Step 3: After a binding and a drop: three unanswered attempts on the primary earn one probe of the other address; the probe failing does not earn another.
	std::cout << "Connection policy, one probe per outage:\n";
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDropped(At(10));
		Check("the drop pause", SecondsOf(policy.NextAttemptAt()), int64_t{10} + ConnectionPolicy::DropPauseSeconds);
		Unanswered(policy, 15 + nth(1));
		Unanswered(policy, 15 + nth(2));
		Check("two failures: no probe yet", policy.BeginAttempt(At(15 + nth(3)), true), false);
		policy.OnNoAnswer(At(15 + nth(3)));
		Check("three failures: the probe", policy.BeginAttempt(At(15 + nth(4)), true), true);
		Check("on the backup", Address(policy.CurrentAddress()), Backup);
		Check("the primary still believed primary", Address(policy.PrimaryAddress()), Primary);
		policy.OnNoAnswer(At(15 + nth(4)));
		Check("the backup's silence is not a primary failure", policy.PrimaryFailures(), uint32_t{3});
		Check("no second probe this outage", policy.BeginAttempt(At(15 + nth(5)), true), false);
		Check("back on the primary", Address(policy.CurrentAddress()), Primary);
	}

	// Step 4: No probe when there is no other address, nor when CME itself terminated the binding: a gateway that terminates has not failed.
	std::cout << "Connection policy, when the probe is withheld:\n";
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDropped(At(0));
		for (int64_t attempt = 1; attempt <= 3; ++attempt)
			Unanswered(policy, nth(attempt));
		Check("no other address: no probe", policy.BeginAttempt(At(nth(4)), false), false);
	}
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDroppedByCme();
		policy.OnDropped(At(0));
		for (int64_t attempt = 1; attempt <= 3; ++attempt)
			Unanswered(policy, nth(attempt));
		Check("dropped by CME: no probe", policy.BeginAttempt(At(nth(4)), true), false);
	}

	// Step 5: A probe answered 27 says the address dialled is the backup: the primary stays the primary, the probe is spent, and the codes in a row continue the one pace at the table's last pause; a binding starts it over.
	std::cout << "Connection policy, designated backup and the growing pause:\n";
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDropped(At(0));
		for (int64_t attempt = 1; attempt <= 3; ++attempt)
			Unanswered(policy, nth(attempt));
		Check("the probe", policy.BeginAttempt(At(nth(4)), true), true);
		Check("27 on the backup: designated backup", static_cast<int>(policy.OnNegotiationReject(27, "NegotiationReject 27: DesignatedBackup")), static_cast<int>(ILink3::RejectVerdict::DesignatedBackup));
		Check("the primary stays the primary", Address(policy.PrimaryAddress()), Primary);
		Check("no hold", static_cast<int>(policy.Hold()), static_cast<int>(ILink3::BindingHold::None));
		policy.OnRefusalEnded(At(nth(4)));
		const std::vector<int64_t> expectedPauses(5, ConnectionPolicy::PauseAfter(4));   // the probe was the fourth failed attempt in a row
		int64_t at = nth(4);
		for (size_t reject = 0; reject < expectedPauses.size(); ++reject)
		{
			Check("pause after code " + std::to_string(reject + 1), policy.LastPauseSeconds(), expectedPauses[reject]);
			Check("next attempt from the attempt's start", SecondsOf(policy.NextAttemptAt()), at + expectedPauses[reject]);
			at += expectedPauses[reject];
			policy.BeginAttempt(At(at), true);
			Check("the primary again, the probe spent", Address(policy.CurrentAddress()), Primary);
			policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable");
			policy.OnRefusalEnded(At(at));
		}
		policy.BeginAttempt(At(at + 300), true);
		policy.OnBound();
		Check("a binding clears the pace", SecondsOf(policy.NextAttemptAt()), SecondsOf(Tools::Timestamp{}));
		policy.OnDropped(At(2000));
		policy.BeginAttempt(At(2005), true);
		policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable");
		policy.OnRefusalEnded(At(2005));
		Check("the pace starts over after a binding", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(1));
	}

	// Step 6: A probe acknowledged means CME promoted the backup: it is the primary from here, and the next outage probes the other way.
	std::cout << "Connection policy, a promoted backup:\n";
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDropped(At(0));
		for (int64_t attempt = 1; attempt <= 3; ++attempt)
			Unanswered(policy, nth(attempt));
		policy.BeginAttempt(At(nth(4)), true);
		Check("bound on the probe: promoted", policy.OnBound(), true);
		Check("the backup is the primary now", Address(policy.PrimaryAddress()), Backup);
		Check("failures start over", policy.PrimaryFailures(), uint32_t{0});
		policy.OnDropped(At(100));
		for (int64_t attempt = 1; attempt <= 3; ++attempt)
			Unanswered(policy, 100 + nth(attempt));
		Check("the next outage probes the old primary", policy.BeginAttempt(At(100 + nth(4)), true), true);
		Check("on the primary address", Address(policy.CurrentAddress()), Primary);
	}

	// Step 7: CME's codes: the port closure holds with its text as the reason, a reset code says the session is forgotten, the rest only end the binding; an identity refusal holds, a transient refusal pauses, 28 on a backup is a designated-backup code too; a reset and a refusal are paced like any failed attempt, and a reset on a live session is no attempt.
	std::cout << "Connection policy, CME's codes:\n";
	{
		ConnectionPolicy policy(ILink3::GatewayAddress::Primary);
		Check("Terminate 0", static_cast<int>(policy.OnTerminateCode(0, "Terminate 0: Finished")), static_cast<int>(ILink3::TerminateVerdict::EndsBinding));
		Check("Terminate 26", static_cast<int>(policy.OnTerminateCode(26, "Terminate 26: DisconnectOrTerminateFromPrimary")), static_cast<int>(ILink3::TerminateVerdict::EndsBinding));
		Check("Terminate 2", static_cast<int>(policy.OnTerminateCode(2, "Terminate 2: Unnegotiated")), static_cast<int>(ILink3::TerminateVerdict::SessionReset));
		Check("Terminate 13", static_cast<int>(policy.OnTerminateCode(13, "Terminate 13: InvalidUUID")), static_cast<int>(ILink3::TerminateVerdict::SessionReset));
		Check("no hold yet", static_cast<int>(policy.Hold()), static_cast<int>(ILink3::BindingHold::None));
		Check("Terminate 8", static_cast<int>(policy.OnTerminateCode(8, "Terminate 8: CMEAdministeredPortClosure")), static_cast<int>(ILink3::TerminateVerdict::PortClosed));
		Check("the port closure holds", static_cast<int>(policy.Hold()), static_cast<int>(ILink3::BindingHold::PortClosed));
		Check("with its text", policy.HoldReason(), std::string("Terminate 8: CMEAdministeredPortClosure"));
		Check("no attempt an hour later", policy.MayAttempt(At(3600)), false);
	}
	{
		ConnectionPolicy policy(ILink3::GatewayAddress::Primary);
		Check("EstablishmentReject 1", static_cast<int>(policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable")), static_cast<int>(ILink3::RejectVerdict::Pause));
		Check("NegotiationReject 28", static_cast<int>(policy.OnNegotiationReject(28, "NegotiationReject 28: NegotiateNotAllowed")), static_cast<int>(ILink3::RejectVerdict::DesignatedBackup));
		Check("so the backup is the primary", Address(policy.PrimaryAddress()), Backup);
		Check("EstablishmentReject 27", static_cast<int>(policy.OnEstablishmentReject(27, "EstablishmentReject 27: DesignatedBackup")), static_cast<int>(ILink3::RejectVerdict::DesignatedBackup));
		Check("EstablishmentReject 0", static_cast<int>(policy.OnEstablishmentReject(0, "EstablishmentReject 0: HMACNotAuthenticated")), static_cast<int>(ILink3::RejectVerdict::IdentityRefusal));
		Check("the identity refusal holds", static_cast<int>(policy.Hold()), static_cast<int>(ILink3::BindingHold::Refused));
		Check("with its text", policy.HoldReason(), std::string("EstablishmentReject 0: HMACNotAuthenticated"));
	}
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDropped(At(0));
		policy.BeginAttempt(At(5), true);
		policy.OnTerminateCode(13, "Terminate 13: InvalidUUID");
		policy.OnRefusalEnded(At(5));
		Check("a reset takes the first pause, like any failed attempt", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(1));
		Check("from the attempt's start", SecondsOf(policy.NextAttemptAt()), 5 + ConnectionPolicy::PauseAfter(1));
		policy.BeginAttempt(At(10), true);
		policy.OnTerminateCode(2, "Terminate 2: Unnegotiated");
		policy.OnRefusalEnded(At(10));
		Check("a second reset in a row takes the second", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(2));
		policy.BeginAttempt(At(25), true);
		policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable");
		policy.OnRefusalEnded(At(25));
		Check("a refusal after them takes the third", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(3));
		policy.BeginAttempt(At(55), true);
		policy.OnBound();
		policy.OnDropped(At(200));
		policy.BeginAttempt(At(205), true);
		policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable");
		policy.OnRefusalEnded(At(205));
		Check("a binding starts the pace over", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(1));
	}
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnDroppedByCme();
		policy.OnTerminateCode(2, "Terminate 2: Unnegotiated");   // a reset ending a live session: the drop paces it, and it is no attempt
		policy.OnDropped(At(0));
		Check("the drop pause after a reset on a live session", SecondsOf(policy.NextAttemptAt()), ConnectionPolicy::DropPauseSeconds);
		policy.BeginAttempt(At(5), true);
		policy.OnEstablishmentReject(1, "EstablishmentReject 1: HMACNotAvailable");
		policy.OnRefusalEnded(At(5));
		Check("the first refused logon after it takes the first pause", policy.LastPauseSeconds(), ConnectionPolicy::PauseAfter(1));
	}

	// Step 8: Leaving a backup instance makes the other address the primary to dial, after the drop pause; a direct Connect is timed from when it was noted.
	std::cout << "Connection policy, leaving a backup instance and a direct connect:\n";
	{
		ConnectionPolicy policy = Bound(0);
		policy.OnAbandonedBackupInstance(At(50));
		Check("the other address is the primary", Address(policy.PrimaryAddress()), Backup);
		Check("after the drop pause", SecondsOf(policy.NextAttemptAt()), int64_t{50} + ConnectionPolicy::DropPauseSeconds);
	}
	{
		ConnectionPolicy policy(ILink3::GatewayAddress::Backup);
		Check("the configured preference is dialled", Address(policy.CurrentAddress()), Backup);
		policy.NoteAttemptStarted(At(200));
		policy.NoteAttemptStarted(At(210));
		policy.OnNoAnswer(At(212));
		Check("paced from the first note", SecondsOf(policy.NextAttemptAt()), int64_t{200} + ConnectionPolicy::PauseAfter(1));
	}

	// Step 9: The keep-alive clock: a Sequence an interval after the last send, flagged lapsed when CME has been silent an interval too, the Terminate after two silent intervals.
	std::cout << "Keep-alive clock:\n";
	{
		using Due = ILink3::KeepAliveClock::Due;
		ILink3::KeepAliveClock clock;
		const Tools::Duration interval = Tools::Duration::FromSeconds(int64_t{30});
		clock.OnSent(At(0));
		clock.OnReceived(At(20));
		Check("nothing due early", static_cast<int>(clock.Check(At(10), interval)), static_cast<int>(Due::Nothing));
		Check("the heartbeat an interval after the send", static_cast<int>(clock.Check(At(30), interval)), static_cast<int>(Due::Sequence));
		Check("flagged lapsed once CME is silent an interval", static_cast<int>(clock.Check(At(50), interval)), static_cast<int>(Due::SequenceLapsed));
		Check("the Terminate after two silent intervals", static_cast<int>(clock.Check(At(80), interval)), static_cast<int>(Due::Terminate));
		clock.OnSent(At(50));
		Check("sent once, the next is due an interval later", static_cast<int>(clock.Check(At(60), interval)), static_cast<int>(Due::Nothing));
		Check("the last send for the owner", SecondsOf(clock.LastSend()), int64_t{50});
	}

	// Step 10: The sent-request ring: what rode a number, nothing for a number that carried no request or whose slot has been reused.
	std::cout << "Sent-request ring:\n";
	{
		ILink3::SentRequestRing ring;
		ring.Record(5, 77);
		ring.Record(7, 0);
		Check("the request on 5", ring.RequestOn(5), uint64_t{77});
		Check("nothing on 6", ring.RequestOn(6), uint64_t{0});
		Check("nothing on 7, which carried none", ring.RequestOn(7), uint64_t{0});
		ring.Record(5 + 4096, 88);
		Check("5's slot reused by 4101", ring.RequestOn(4101), uint64_t{88});
		Check("so 5 is no longer attributed", ring.RequestOn(5), uint64_t{0});
	}

	// Step 11: The inbound stream: a gap opens a request for exactly the missing range, a grant shrinks it, the last granted number landing concludes it, held frames come out in order, and the batch limit and the lowest held number bound the request.
	std::cout << "Inbound stream:\n";
	{
		using Standing = ILink3::InboundStream::Standing;
		ILink3::InboundStream inbound;
		inbound.Reset(10);
		Check("both sides from the client's number", inbound.ExchangeNextSeqNo(), uint32_t{10});
		Check("not behind", inbound.IsClientBehindExchange(), false);
		inbound.OnExchangeNextSeqNo(15);
		inbound.OnExchangeNextSeqNo(12);
		Check("the exchange's number only grows", inbound.ExchangeNextSeqNo(), uint32_t{15});
		Check("behind", inbound.IsClientBehindExchange(), true);
		Check("the request asks for [10..15)", inbound.OpenRetransmitRequest(), uint32_t{15});
		Check("a request is out", inbound.HasRetransmitRequestOut(), true);
		Check("a grant of three shrinks it", inbound.OnRetransmission(10, 3), true);
		Check("to [10..13)", inbound.RetransmitRequestEndNextSeqNum(), uint32_t{13});
		Check("10 is due", static_cast<int>(inbound.StandingOf(10)), static_cast<int>(Standing::Due));
		Check("9 is behind", static_cast<int>(inbound.StandingOf(9)), static_cast<int>(Standing::Behind));
		Check("12 is ahead", static_cast<int>(inbound.StandingOf(12)), static_cast<int>(Standing::Ahead));
		inbound.Advance();
		const std::vector<uint8_t> frame{1, 2, 3, 4};
		inbound.Hold(12, frame.data(), frame.size(), Tools::Timestamp{int64_t{42}});
		inbound.OnNumberLanded(12);
		Check("the last granted number landing concludes the request", inbound.HasRetransmitRequestOut(), false);
		ILink3::HeldBusinessMessage held;
		Check("11 is not held", inbound.TakeHeld(held), false);
		inbound.Advance();
		Check("12 comes out when its turn comes", inbound.TakeHeld(held), true);
		Check("with its bytes", held.Frame.size(), size_t{4});
		Check("and its arrival", held.NicTimestamp.NanosSinceEpoch, int64_t{42});
		Check("taken once", inbound.TakeHeld(held), false);
		inbound.Advance();
		Check("the next request asks for [13..15)", inbound.OpenRetransmitRequest(), uint32_t{15});
		Check("a grant of nothing is refused", inbound.OnRetransmission(13, 0), false);
	}
	{
		ILink3::InboundStream inbound;
		inbound.Reset(1);
		inbound.OnExchangeNextSeqNo(100);
		const std::vector<uint8_t> frame{9};
		inbound.Hold(50, frame.data(), frame.size(), Tools::Timestamp{});
		Check("the request stops at the lowest held number", inbound.OpenRetransmitRequest(), uint32_t{50});
		Check("a grant with no request out is untouched", ILink3::InboundStream{}.OnRetransmission(1, 0), true);
	}
	{
		ILink3::InboundStream inbound;
		inbound.Reset(1);
		inbound.OnExchangeNextSeqNo(10000);
		Check("the request stops at the batch limit", inbound.OpenRetransmitRequest(), uint32_t{1} + ILink3::InboundStream::RetransmitBatchLimit);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
