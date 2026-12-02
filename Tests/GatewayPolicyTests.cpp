// Offline test of the gateway's connection policy against the sequences CME dealt us in October
// 2026, replayed through a scripted connection: a primary that refuses or stays silent, a backup
// that answers 27, a Terminate that forgets the session, the port closure, an identity refusal, and
// a promoted backup. The clock is the test's, so a weekend of attempts runs in a moment. What is
// checked is what CME counts: which address each logon message went to, how many went in any
// sixty seconds, that the backup is dialled once per outage and only after a bound primary has
// failed, that a forgotten session is not resumed, and that a closed port ends attempts.
//
//   GatewayPolicyTests   (no arguments)

#include "MarketSegmentGateway.hpp"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <span>
#include <stdexcept>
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

	// Report one sequence comparison, the entries joined for reading.
	void CheckSequence(const std::string& what, const std::vector<std::string>& actual, const std::vector<std::string>& expected)
	{
		const auto join = [](const std::vector<std::string>& entries) { std::string text; for (const std::string& entry : entries) text += (text.empty() ? "" : " ") + entry; return text.empty() ? std::string("(none)") : text; };
		if (actual == expected)
			std::cout << "  ok:   " << what << " = " << join(actual) << "\n";
		else
		{
			std::cout << "  FAIL: " << what << " = " << join(actual) << " (expected " << join(expected) << ")\n";
			++g_failures;
		}
	}

	constexpr const char* PrimaryIp = "10.0.0.1";
	constexpr const char* BackupIp = "10.0.0.2";

	// One scripted connection attempt: refused at the transport, or accepted with one scripted answer per logon message sent (an empty answer is silence).
	struct ScriptedAttempt
	{
		bool Refuse = false;
		std::vector<std::vector<uint8_t>> Replies;
	};

	// The connection the gateway template is stamped out with here: it dials a script instead of a network. The script and the record are static because the gateway constructs its connection itself.
	class ScriptedConnection
	{
		bool _open = false;
		std::string _ip;
		std::vector<std::vector<uint8_t>> _replies;
		size_t _nextReply = 0;
		std::deque<std::vector<uint8_t>> _pending;

	public:
		Tools::Timestamp LastNicTimestamp;

		// No adapter here: nothing is transmit-stamped, as on a kernel socket.
		static constexpr bool StampsTransmits = false;
		uint32_t SentBytes() const { return 0; }
		template <typename OnStamp>
		void PollTransmitStamps(OnStamp&&) {}

		static inline std::deque<ScriptedAttempt> Script;                 // consumed one per Connect; an empty script refuses
		static inline std::vector<std::string> Dialled;                   // the address of every Connect
		static inline std::vector<int64_t> DialledAtSeconds;             // the test clock's second of every Connect made through Run, for the sixty-second count
		static inline std::vector<std::string> Sent;                      // "<address>:<template>" for every message the gateway sent
		static inline std::vector<std::vector<uint8_t>> SentFrames;      // every frame the gateway sent, for decoding a request's fields
		static inline std::deque<std::vector<uint8_t>> FromExchange;      // messages the exchange sends unprompted while bound

		static void Reset()
		{
			Script.clear();
			Dialled.clear();
			DialledAtSeconds.clear();
			Sent.clear();
			SentFrames.clear();
			FromExchange.clear();
		}

		void Connect(const std::string& ip, uint16_t, int = 10, int = 2000)
		{
			Dialled.push_back(ip);
			ScriptedAttempt attempt;
			if (!Script.empty())
			{
				attempt = std::move(Script.front());
				Script.pop_front();
			}
			else
				attempt.Refuse = true;
			if (attempt.Refuse)
				throw std::runtime_error("connection refused (scripted)");
			_open = true;
			_ip = ip;
			_replies = std::move(attempt.Replies);
			_nextReply = 0;
			_pending.clear();
		}

		void SetNonBlocking() {}
		bool IsOpen() const { return _open; }
		void Close() { _open = false; }

		void SendAll(std::span<const uint8_t> data)
		{
			if (!_open)
				throw std::runtime_error("send on a closed connection");
			ILink3::FramedMessage message{};
			if (!ILink3::TryFrame(data, message))
				throw std::runtime_error("the gateway sent an unframeable message");
			Sent.push_back((_ip == PrimaryIp ? "primary:" : "backup:") + std::to_string(message.TemplateId));
			SentFrames.emplace_back(data.begin(), data.end());
			const bool isLogon = message.TemplateId == ILink3::Negotiate::TemplateId || message.TemplateId == ILink3::Establish::TemplateId;
			if (isLogon && _nextReply < _replies.size())
			{
				if (!_replies[_nextReply].empty())
					_pending.push_back(_replies[_nextReply]);
				++_nextReply;
			}
		}

		ssize_t Recv(std::span<uint8_t> buffer)
		{
			if (!_open)
				return 0;
			if (_pending.empty() && !FromExchange.empty())
			{
				_pending.push_back(std::move(FromExchange.front()));
				FromExchange.pop_front();
			}
			if (_pending.empty())
				return -1;
			const std::vector<uint8_t>& frame = _pending.front();
			std::memcpy(buffer.data(), frame.data(), frame.size());
			const ssize_t n = static_cast<ssize_t>(frame.size());
			_pending.pop_front();
			return n;
		}
	};

	using Gateway = ILink3::BasicMarketSegmentGateway<ScriptedConnection>;

	// One of CME's messages, framed as it would arrive.
	template <typename Message>
	std::vector<uint8_t> Reply(const Message& body)
	{
		std::vector<uint8_t> frame(512);
		const size_t length = ILink3::FrameMessage(frame, Message::TemplateId, Message::BlockLength, &body, sizeof(body), 0);
		frame.resize(length);
		return frame;
	}

	// Every RetransmitRequest the gateway sent, decoded.
	std::vector<ILink3::RetransmitRequest> SentRetransmitRequests()
	{
		std::vector<ILink3::RetransmitRequest> requests;
		for (const std::vector<uint8_t>& frame : ScriptedConnection::SentFrames)
		{
			ILink3::FramedMessage message{};
			if (ILink3::TryFrame(frame, message) && message.TemplateId == ILink3::RetransmitRequest::TemplateId)
				requests.push_back(*message.As<ILink3::RetransmitRequest>());
		}
		return requests;
	}

	std::vector<uint8_t> NegotiationResponse()
	{
		ILink3::NegotiationResponse body{};
		body.FaultToleranceIndicator = ILink3::FTI::Primary;
		return Reply(body);
	}

	std::vector<uint8_t> EstablishmentAck(ILink3::FTI faultToleranceIndicator = ILink3::FTI::Primary, uint32_t nextSeqNo = 1, uint64_t previousUuid = 0, uint32_t previousSeqNo = 0)
	{
		ILink3::EstablishmentAck body{};
		body.NextSeqNo = nextSeqNo;
		body.PreviousUUID = previousUuid;
		body.PreviousSeqNo = previousSeqNo;
		body.KeepAliveInterval = 30000;
		body.FaultToleranceIndicator = faultToleranceIndicator;
		return Reply(body);
	}

	// CME granting a retransmit request for the session id `lastUuid`, the replays to follow.
	std::vector<uint8_t> Retransmission(uint64_t lastUuid, uint32_t fromSeqNo, uint16_t msgCount)
	{
		ILink3::Retransmission body{};
		body.LastUUID = lastUuid;
		body.FromSeqNo = fromSeqNo;
		body.MsgCount = msgCount;
		return Reply(body);
	}

	std::vector<uint8_t> RetransmitReject(uint16_t errorCode)
	{
		ILink3::RetransmitReject body{};
		body.ErrorCodes = errorCode;
		return Reply(body);
	}

	// CME's heartbeat, naming the next number it will send.
	std::vector<uint8_t> Sequence(uint32_t nextSeqNo)
	{
		ILink3::Sequence body{};
		body.NextSeqNo = nextSeqNo;
		body.FaultToleranceIndicator = ILink3::FTI::Primary;
		body.KeepAliveIntervalLapsed = ILink3::KeepAliveLapsed::NotLapsed;
		return Reply(body);
	}

	// A business message as CME numbers it: the session id and sequence number lead every one.
	std::vector<uint8_t> Business(uint64_t uuid, uint32_t seqNum)
	{
		ILink3::BusinessReject body{};
		body.SeqNum = seqNum;
		body.UUID = uuid;
		return Reply(body);
	}

	std::vector<uint8_t> NegotiationReject(uint16_t errorCode, ILink3::FTI faultToleranceIndicator)
	{
		ILink3::NegotiationReject body{};
		body.ErrorCodes = errorCode;
		body.FaultToleranceIndicator = faultToleranceIndicator;
		return Reply(body);
	}

	std::vector<uint8_t> EstablishmentReject(uint16_t errorCode, ILink3::FTI faultToleranceIndicator)
	{
		ILink3::EstablishmentReject body{};
		body.ErrorCodes = errorCode;
		body.FaultToleranceIndicator = faultToleranceIndicator;
		return Reply(body);
	}

	std::vector<uint8_t> Terminate(uint16_t errorCode)
	{
		ILink3::Terminate body{};
		body.ErrorCodes = errorCode;
		return Reply(body);
	}

	// A settings file in code: one segment with both addresses, credentials that sign but are never checked.
	ILink3::ILink3Config NewConfig()
	{
		ILink3::ILink3Config config;
		config.Environment = ILink3::Environment::NewRelease;
		config.GFID = std::string("TEST");
		config.SessionID = std::string("TST");
		config.AccessKeyID = std::string("ACCESSKEYID000000000");
		config.SecretKey.Set("QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVowMTIzNDU2Nzg5");
		config.Port = 1;
		ILink3::MarketSegment marketSegment;
		marketSegment.MarketSegmentID = 64;
		marketSegment.Description = "test";
		marketSegment.PrimaryIPAddress = PrimaryIp;
		marketSegment.SecondaryIPAddress = BackupIp;
		config.MarketSegments.push_back(marketSegment);
		return config;
	}

	ScriptedAttempt Accepting() { return ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck()}}; }
	ScriptedAttempt Refusing() { return ScriptedAttempt{true, {}}; }

	size_t Count(const std::vector<std::string>& record, const std::string& prefix)
	{
		return static_cast<size_t>(std::count_if(record.begin(), record.end(), [&](const std::string& entry) { return entry.rfind(prefix, 0) == 0; }));
	}

	// The start of the n-th unanswered attempt in a row, the first at second 0: the policy's own pauses, summed.
	int64_t NthAttemptStart(int64_t attempt)
	{
		int64_t start = 0;
		for (uint32_t made = 1; made < attempt; ++made)
			start += ILink3::ConnectionPolicy::PauseAfter(made);
		return start;
	}

	// How many unanswered attempts in a row start within `seconds` of the first.
	size_t AttemptsWithin(int64_t seconds)
	{
		size_t count = 0;
		while (NthAttemptStart(static_cast<int64_t>(count) + 1) <= seconds)
			++count;
		return count;
	}

	// Call the policy once a second over a span of the test's clock, and return how many attempts it made.
	size_t Run(Gateway& gateway, Tools::Timestamp from, int64_t seconds)
	{
		const size_t before = ScriptedConnection::Dialled.size();
		for (int64_t second = 0; second <= seconds; ++second)
		{
			const Tools::Timestamp now = from + Tools::Duration::FromSeconds(second);
			const size_t dialled = ScriptedConnection::Dialled.size();
			gateway.MaybeReconnect(/*partyDetailsListId*/ 0, now);
			if (ScriptedConnection::Dialled.size() != dialled)
				ScriptedConnection::DialledAtSeconds.push_back(now.NanosSinceEpoch / 1'000'000'000);
		}
		return ScriptedConnection::Dialled.size() - before;
	}

	// The most dials that fall in any sixty-second span, edges included: what CME's port closure counts, on its strictest reading.
	size_t MostDialsInAnyMinute()
	{
		const std::vector<int64_t>& seconds = ScriptedConnection::DialledAtSeconds;
		size_t most = 0;
		for (size_t first = 0; first < seconds.size(); ++first)
		{
			size_t count = 0;
			for (size_t next = first; next < seconds.size() && seconds[next] - seconds[first] <= 60; ++next)
				++count;
			most = std::max(most, count);
		}
		return most;
	}
}

int main()
{
	const ILink3::ILink3Config config = NewConfig();
	const Tools::Timestamp base = Tools::Timestamp::UtcNow();
	const auto at = [&](int64_t seconds) { return base + Tools::Duration::FromSeconds(seconds); };

	// Step 1: A fresh gateway binds on the primary with one Negotiate and one Establish.
	std::cout << "A fresh bind:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		Check("bound", gateway.MaybeReconnect(0, at(0)), true);
		Check("messages sent", ScriptedConnection::Sent.size(), size_t{2});
		Check("both to the primary", Count(ScriptedConnection::Sent, "primary:"), size_t{2});
		Check("state", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
	}

	// Step 2: Before any binding, the primary refusing at the transport never sends us to the backup, and attempts keep to the growing pace.
	std::cout << "No binding yet, primary unreachable:\n";
	{
		ScriptedConnection::Reset();
		Gateway gateway(config, 64, nullptr);
		const size_t attempts = Run(gateway, at(0), 120);
		Check("attempts in two minutes at the growing pace", attempts, AttemptsWithin(120));
		Check("never four dials in any sixty seconds, edges included", MostDialsInAnyMinute() <= size_t{3}, true);
		Check("backup never dialled", Count(ScriptedConnection::Dialled, BackupIp), size_t{0});
	}

	// Step 3: After a bound primary goes unreachable, the backup is probed once, after three primary failures, and only once per outage.
	std::cout << "Bound primary lost, backup probed once:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		gateway.DropConnection();
		ScriptedConnection::Dialled.clear();
		ScriptedConnection::DialledAtSeconds.clear();
		Run(gateway, at(16), 300);
		const std::vector<std::string>& dialled = ScriptedConnection::Dialled;
		Check("primary failures before the probe", static_cast<size_t>(std::find(dialled.begin(), dialled.end(), BackupIp) - dialled.begin()), size_t{3});
		Check("backup dialled once in five minutes", Count(dialled, BackupIp), size_t{1});
		Check("never four dials in any sixty seconds, edges included", MostDialsInAnyMinute() <= size_t{3}, true);
	}

	// Step 4: The probe answered with 27: the backup is CME's backup, so the primary stays the primary, no second probe follows, and the next attempt waits the fourth pause, the probe being the fourth failed attempt in a row.
	std::cout << "Backup answers 27:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		gateway.DropConnection();
		for (int i = 0; i < 3; ++i)
			ScriptedConnection::Script.push_back(Refusing());
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationReject(27, ILink3::FTI::Backup)}});
		ScriptedConnection::Sent.clear();
		const int64_t probeAt = 16 + NthAttemptStart(4);   // the fourth attempt: the drop pause, then three at the growing pace
		Run(gateway, at(16), probeAt - 16 + 1);   // three refusals, then the probe
		Check("one logon message to the backup", Count(ScriptedConnection::Sent, "backup:"), size_t{1});
		Check("primary still believed primary", static_cast<int>(gateway.PrimaryAddress()), static_cast<int>(ILink3::GatewayAddress::Primary));
		const size_t dialledAfterReject = ScriptedConnection::Dialled.size();
		Run(gateway, at(probeAt + 1), ILink3::ConnectionPolicy::PauseAfter(4) - 2);   // inside the pause that runs from the probe's start
		Check("no attempt inside the pause", ScriptedConnection::Dialled.size() - dialledAfterReject, size_t{0});
		Run(gateway, at(probeAt + ILink3::ConnectionPolicy::PauseAfter(4)), 200);
		Check("attempts resume after the pause", ScriptedConnection::Dialled.size() > dialledAfterReject, true);
		Check("backup not dialled again this outage", Count(ScriptedConnection::Dialled, BackupIp), size_t{1});
	}

	// Step 5: The probe answered as the primary: CME promoted the backup, and it is the primary from here.
	std::cout << "Backup promoted:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		gateway.DropConnection();
		for (int i = 0; i < 3; ++i)
			ScriptedConnection::Script.push_back(Refusing());
		ScriptedConnection::Script.push_back(Accepting());
		Run(gateway, at(16), NthAttemptStart(4) + 10);   // three refusals, then the probe
		Check("bound", gateway.IsSessionOpen(), true);
		Check("on the backup address", static_cast<int>(gateway.CurrentAddress()), static_cast<int>(ILink3::GatewayAddress::Backup));
		Check("now believed primary", static_cast<int>(gateway.PrimaryAddress()), static_cast<int>(ILink3::GatewayAddress::Backup));
	}

	// Step 6: A Terminate from CME is not a gateway failure: no probe follows it.
	std::cout << "Dropped by CME's own Terminate:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		ScriptedConnection::FromExchange.push_back(Terminate(0));
		bool raised = false;
		try { gateway.Poll(); } catch (const std::exception&) { raised = true; }
		Check("the Terminate is raised to the owner", raised, true);
		Check("disconnected", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Disconnected));
		ScriptedConnection::Dialled.clear();
		Run(gateway, at(16), 200);
		Check("attempts made", ScriptedConnection::Dialled.size() > size_t{3}, true);
		Check("backup never dialled", Count(ScriptedConnection::Dialled, BackupIp), size_t{0});
	}

	// Step 7: Terminate 8 closes the port: no attempt follows, however long the test waits.
	std::cout << "Port closed:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {Terminate(8)}});
		Gateway gateway(config, 64, nullptr);
		Check("not bound", gateway.MaybeReconnect(0, at(0)), false);
		Check("hold", static_cast<int>(gateway.Hold()), static_cast<int>(ILink3::BindingHold::PortClosed));
		Check("hold reason names the code", gateway.HoldReason(), std::string("Terminate 8: CMEAdministeredPortClosure"));
		ScriptedConnection::Script.push_back(Accepting());
		Run(gateway, at(1), 3600);
		Check("no attempt in the hour after", ScriptedConnection::Dialled.size(), size_t{1});
	}

	// Step 8: An identity refusal ends attempts too.
	std::cout << "Identity refused:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentReject(0, ILink3::FTI::Primary)}});
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		Check("hold", static_cast<int>(gateway.Hold()), static_cast<int>(ILink3::BindingHold::Refused));
		Check("hold reason names the code", gateway.HoldReason(), std::string("EstablishmentReject 0: HMACNotAuthenticated"));
		Run(gateway, at(1), 3600);
		Check("no attempt in the hour after", ScriptedConnection::Dialled.size(), size_t{1});
	}

	// Step 9: A stored session CME has forgotten (Terminate 2 to its Establish) is not resumed: the next attempt negotiates a new id, after the first pause like any failed attempt, and the reset is on record for the owner's registration.
	std::cout << "Forgotten session:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = std::filesystem::temp_directory_path() / "GatewayPolicyTests" / std::to_string(base.NanosSinceEpoch);
		std::filesystem::create_directories(sessionDirectory);
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		gateway.DropConnection();
		ScriptedConnection::Sent.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {Terminate(2)}});
		Run(gateway, at(16), 1);
		CheckSequence("the resume sent an Establish alone", ScriptedConnection::Sent, {"primary:503"});
		Check("reset on record", gateway.LastResetAt().NanosSinceEpoch != 0, true);
		ScriptedConnection::Sent.clear();
		ScriptedConnection::Script.push_back(Accepting());
		Run(gateway, at(17), 3);
		Check("no attempt inside the pause", ScriptedConnection::Sent.size(), size_t{0});
		Run(gateway, at(16 + ILink3::ConnectionPolicy::PauseAfter(1)), 5);
		CheckSequence("the next attempt negotiates afresh, the first pause after the reset", ScriptedConnection::Sent, {"primary:500", "primary:503"});
		Check("a new session id", gateway.Uuid() != firstUuid, true);
		Check("bound", gateway.IsSessionOpen(), true);
		std::filesystem::remove_all(sessionDirectory.parent_path());
	}

	// Step 10: Told it is bound to a backup instance, the gateway leaves politely and the other address becomes the primary to dial.
	std::cout << "Bound to a backup instance:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		ScriptedConnection::Sent.clear();
		gateway.AbandonBackupInstance();
		Check("a Terminate went out", Count(ScriptedConnection::Sent, "primary:507"), size_t{1});
		Check("disconnected", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Disconnected));
		Check("the backup address is now the primary to dial", static_cast<int>(gateway.PrimaryAddress()), static_cast<int>(ILink3::GatewayAddress::Backup));
		ScriptedConnection::Dialled.clear();
		ScriptedConnection::Script.push_back(Accepting());
		Run(gateway, at(20), 5);   // the polite Terminate waits two real seconds for CME's reply before the pause starts
		CheckSequence("dialled the backup address", ScriptedConnection::Dialled, {BackupIp});
	}

	// Step 11: CME's code tables as text: the name beside the number, "unknown" for a code the table does not list.
	std::cout << "Code tables:\n";
	Check("Terminate 2", ILink3::ToText<ILink3::TerminateErrorCode>(2), std::string("2: Unnegotiated"));
	Check("Terminate 26", ILink3::ToText<ILink3::TerminateErrorCode>(26), std::string("26: DisconnectOrTerminateFromPrimary"));
	Check("NegotiationReject 27", ILink3::ToText<ILink3::NegotiationRejectErrorCode>(27), std::string("27: DesignatedBackup"));
	Check("EstablishmentReject 11", ILink3::ToText<ILink3::EstablishmentRejectErrorCode>(11), std::string("11: InvalidKeepAliveInterval"));
	Check("RetransmitReject 2", ILink3::ToText<ILink3::RetransmitRejectErrorCode>(2), std::string("2: RequestLimitExceeded"));
	Check("an unlisted code", ILink3::ToText<ILink3::TerminateErrorCode>(99), std::string("99: unknown"));

	// Step 12: Terminate 4 to a Negotiate says CME already holds the id as negotiated (its response never reached us): the next attempt establishes alone, under the same id, and binds.
	std::cout << "Already negotiated:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = std::filesystem::temp_directory_path() / "GatewayPolicyTests" / (std::to_string(base.NanosSinceEpoch) + "-negotiated");
		std::filesystem::create_directories(sessionDirectory);
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {Terminate(4)}});
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		Check("not bound", gateway.MaybeReconnect(0, at(0)), false);
		const uint64_t uuid = gateway.Uuid();
		CheckSequence("one Negotiate", ScriptedConnection::Sent, {"primary:500"});
		Check("no hold", static_cast<int>(gateway.Hold()), static_cast<int>(ILink3::BindingHold::None));
		Check("the failure, for the owner's alert", gateway.LastAttemptFailure(), std::string("Negotiate got Terminate 4: AlreadyNegotiated"));
		ScriptedConnection::Sent.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {EstablishmentAck()}});
		Run(gateway, at(ILink3::ConnectionPolicy::PauseAfter(1)), 5);   // after the first pause
		CheckSequence("the next attempt establishes alone", ScriptedConnection::Sent, {"primary:503"});
		Check("under the same session id", gateway.Uuid(), uuid);
		Check("bound", gateway.IsSessionOpen(), true);
		Check("attempts counted", gateway.AttemptCount(), uint32_t{2});
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 13: A forgotten session's stream is recovered in full under the new id before the current stream is served: 2599 messages owed, asked for 2500 at a time under the previous id, replayed and delivered in order, a restart in the middle carrying on from the page, and a live message of the new session held until the old one is done.
	std::cout << "Previous session recovered first:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = std::filesystem::temp_directory_path() / "GatewayPolicyTests" / (std::to_string(base.NanosSinceEpoch) + "-previous");
		std::filesystem::create_directories(sessionDirectory);
		std::vector<std::pair<uint64_t, uint32_t>> delivered;   // (session id, number) in the order the owner saw them
		const auto record = [&](const ILink3::FramedMessage& message)
		{
			uint32_t sequenceNumber = 0;
			uint64_t uuid = 0;
			std::memcpy(&sequenceNumber, message.Body, sizeof(sequenceNumber));
			std::memcpy(&uuid, message.Body + sizeof(sequenceNumber), sizeof(uuid));
			delivered.emplace_back(uuid, sequenceNumber);
		};
		uint64_t firstUuid = 0;
		uint64_t secondUuid = 0;
		{
			// Step 13a: Bound on the first id, one message delivered under it, then CME forgets it.
			ScriptedConnection::Script.push_back(Accepting());
			Gateway gateway(config, 64, nullptr, false, sessionDirectory);
			gateway.BusinessMessage = record;
			gateway.MaybeReconnect(0, at(0));
			firstUuid = gateway.Uuid();
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, 1));
			gateway.Poll();
			Check("one message delivered under the first session", delivered.size(), size_t{1});
			ScriptedConnection::FromExchange.push_back(Terminate(2));
			try { gateway.Poll(); } catch (const std::exception&) {}
			Check("disconnected", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Disconnected));

			// Step 13b: The new id's ack says CME sent up to 2600 under the first: [2..2601) is owed, asked for under the first id 2500 at a time, and the first batch is delivered in order.
			ScriptedConnection::Sent.clear();
			ScriptedConnection::SentFrames.clear();
			ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 2600)}});
			ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 2, 2500));
			for (uint32_t sequenceNumber = 2; sequenceNumber <= 2501; ++sequenceNumber)
				ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
			Run(gateway, at(77), 1);   // past the pause; the drain delivers the batch and asks for the rest, then waits out its three seconds
			secondUuid = gateway.Uuid();
			Check("a new session id", secondUuid != firstUuid, true);
			const std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
			Check("two requests so far", requests.size(), size_t{2});
			if (requests.size() == 2)
			{
				Check("the first under the previous id", requests[0].LastUUID, firstUuid);
				Check("from the number owed", requests[0].FromSeqNo, uint32_t{2});
				Check("2500 at a time", requests[0].MsgCount, uint16_t{2500});
				Check("the second for the rest", requests[1].FromSeqNo, uint32_t{2502});
				Check("the 99 left", requests[1].MsgCount, uint16_t{99});
			}
			Check("the first batch delivered", delivered.size(), size_t{2501});
			Check("still recovering", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Recovering));
			Check("still owed", gateway.IsClientBehindExchangeInboundSeqNum(), true);
			gateway.DropConnection();
		}

		// Step 13c: A restart (a new gateway on the same page) resumes the session and the unfinished recovery: it asks for [2502..2601) again, a live message of the current session arriving mid-replay waits, and the old session's rest comes first.
		ScriptedConnection::Sent.clear();
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {EstablishmentAck(ILink3::FTI::Primary, 1, secondUuid, 0)}});
		ScriptedConnection::FromExchange.push_back(Business(secondUuid, 1));   // live, under the current session: held until the previous one is done
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 2502, 99));
		for (uint32_t sequenceNumber = 2502; sequenceNumber <= 2600; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		Gateway restarted(config, 64, nullptr, false, sessionDirectory);
		restarted.BusinessMessage = record;
		Check("bound again", restarted.MaybeReconnect(0, at(200)), true);
		CheckSequence("an Establish alone, then the request for the rest", ScriptedConnection::Sent, {"primary:503", "primary:508"});
		const std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
		if (requests.size() == 1)
		{
			Check("under the previous id", requests[0].LastUUID, firstUuid);
			Check("from where the page left off", requests[0].FromSeqNo, uint32_t{2502});
			Check("the 99 left", requests[0].MsgCount, uint16_t{99});
		}
		Check("everything delivered", delivered.size(), size_t{2601});
		bool inOrder = delivered.size() == 2601;
		for (size_t i = 0; inOrder && i < 2600; ++i)
			inOrder = delivered[i].first == firstUuid && delivered[i].second == static_cast<uint32_t>(i + 1);
		Check("the old session's 2600 first, in order", inOrder, true);
		Check("then the live message of the current session", delivered.size() == 2601 && delivered.back().first == secondUuid && delivered.back().second == 1, true);
		Check("established", static_cast<int>(restarted.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("nothing more owed", restarted.IsClientBehindExchangeInboundSeqNum(), false);
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 14: CME refusing the previous session's request ends that recovery alone: raised to the owner, the binding kept, the current stream served.
	std::cout << "Previous session's recovery refused:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = std::filesystem::temp_directory_path() / "GatewayPolicyTests" / (std::to_string(base.NanosSinceEpoch) + "-refused");
		std::filesystem::create_directories(sessionDirectory);
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		ScriptedConnection::FromExchange.push_back(Terminate(2));
		try { gateway.Poll(); } catch (const std::exception&) {}
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 5)}});
		ScriptedConnection::FromExchange.push_back(RetransmitReject(0));
		bool raised = false;
		try { Run(gateway, at(77), 1); } catch (const std::exception&) { raised = true; }
		Check("raised to the owner", raised, true);
		Check("the binding kept", gateway.IsSessionOpen(), true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("nothing owed", gateway.IsClientBehindExchangeInboundSeqNum(), false);
		std::filesystem::remove_all(sessionDirectory);
	}

	// The recovery scenarios below share these: a session directory of their own, a recorder of what the owner was given (session id, number) in order, a forget (CME's Terminate 2 while bound), and a drain of everything the exchange has queued, counting what the owner raised.
	using Delivered = std::vector<std::pair<uint64_t, uint32_t>>;
	const auto newDirectory = [&](const char* name)
	{
		const std::filesystem::path sessionDirectory = std::filesystem::temp_directory_path() / "GatewayPolicyTests" / (std::to_string(base.NanosSinceEpoch) + "-" + name);
		std::filesystem::create_directories(sessionDirectory);
		return sessionDirectory;
	};
	const auto recorderFor = [](Delivered& delivered)
	{
		return [&delivered](const ILink3::FramedMessage& message)
		{
			uint32_t sequenceNumber = 0;
			uint64_t uuid = 0;
			std::memcpy(&sequenceNumber, message.Body, sizeof(sequenceNumber));
			std::memcpy(&uuid, message.Body + sizeof(sequenceNumber), sizeof(uuid));
			delivered.emplace_back(uuid, sequenceNumber);
		};
	};
	const auto forget = [](Gateway& gateway)
	{
		ScriptedConnection::FromExchange.push_back(Terminate(2));
		try { gateway.Poll(); } catch (const std::exception&) {}
	};
	const auto drain = [](Gateway& gateway)
	{
		int raised = 0;
		for (int polls = 0; polls < 20000 && !ScriptedConnection::FromExchange.empty(); ++polls)
			try { gateway.Poll(); } catch (const std::exception&) { ++raised; }
		gateway.Poll();
		return raised;
	};
	const auto inOrder = [](const Delivered& delivered, uint64_t uuid, uint32_t from, uint32_t to, size_t index)
	{
		if (delivered.size() < index + (to - from + 1))
			return false;
		for (uint32_t sequenceNumber = from; sequenceNumber <= to; ++sequenceNumber, ++index)
			if (delivered[index].first != uuid || delivered[index].second != sequenceNumber)
				return false;
		return true;
	};

	// Step 15: An acknowledgment naming some other session as the previous one means nothing to recover from it; a gap in the current stream is recovered under the current id as ever.
	std::cout << "Previous session named differently:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("other");
		Delivered delivered;
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, 123456789, 9)}});
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		Check("bound", gateway.MaybeReconnect(0, at(0)), true);
		Check("no request", SentRetransmitRequests().size(), size_t{0});
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		ScriptedConnection::FromExchange.push_back(Sequence(3));   // CME has sent 1 and 2 that we never saw
		gateway.Poll();
		const std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
		Check("one request, for the current stream", requests.size(), size_t{1});
		if (requests.size() == 1)
		{
			Check("under the current id", requests[0].LastUUID, gateway.Uuid());
			Check("from 1", requests[0].FromSeqNo, uint32_t{1});
			Check("two missing", requests[0].MsgCount, uint16_t{2});
		}
		Check("recovering", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Recovering));
		ScriptedConnection::FromExchange.push_back(Retransmission(gateway.Uuid(), 1, 2));
		ScriptedConnection::FromExchange.push_back(Business(gateway.Uuid(), 1));
		ScriptedConnection::FromExchange.push_back(Business(gateway.Uuid(), 2));
		Check("nothing raised", drain(gateway), 0);
		Check("both delivered in order", inOrder(delivered, gateway.Uuid(), 1, 2, 0), true);
		Check("established again", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 16: Nothing owed under the forgotten session (CME's last number is below what was delivered): no request, straight to Established.
	std::cout << "Nothing owed by the previous session:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("nothing-owed");
		Delivered delivered;
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		ScriptedConnection::FromExchange.push_back(Business(firstUuid, 1));
		gateway.Poll();
		forget(gateway);
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 1)}});
		Run(gateway, at(300), 1);
		Check("bound on a new id", gateway.IsSessionOpen() && gateway.Uuid() != firstUuid, true);
		Check("no request", SentRetransmitRequests().size(), size_t{0});
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("only the one message ever delivered", delivered.size(), size_t{1});
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 17: The week's first binding: CME published for us under its default id 0 before it, and the acknowledgment says so; that stream is recovered under id 0 before anything else.
	std::cout << "CME's default stream at the start of the week:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("week-start");
		Delivered delivered;
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, 0, 3)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(0, 1, 3));
		for (uint32_t sequenceNumber = 1; sequenceNumber <= 3; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(0, sequenceNumber));
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		Check("bound", gateway.MaybeReconnect(0, at(0)), true);
		const std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
		Check("one request", requests.size(), size_t{1});
		if (requests.size() == 1)
		{
			Check("under id 0", requests[0].LastUUID, uint64_t{0});
			Check("from 1", requests[0].FromSeqNo, uint32_t{1});
			Check("the three published", requests[0].MsgCount, uint16_t{3});
		}
		Check("delivered in order under id 0", inOrder(delivered, 0, 1, 3, 0) && delivered.size() == 3, true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("nothing owed", gateway.IsClientBehindExchangeInboundSeqNum(), false);
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 18: Replays out of order are held for their turn, a repeat is dropped, a grant short of the request shrinks it and the rest is asked for next, and only after the old stream is whole does the current stream's own gap get recovered.
	std::cout << "Out of order, repeated, granted short:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("disorder");
		Delivered delivered;
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 6)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 3));   // three of the six asked for
		ScriptedConnection::FromExchange.push_back(Business(firstUuid, 2));
		ScriptedConnection::FromExchange.push_back(Business(firstUuid, 1));
		ScriptedConnection::FromExchange.push_back(Business(firstUuid, 3));
		ScriptedConnection::FromExchange.push_back(Business(firstUuid, 1));   // a repeat
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 4, 3));
		for (uint32_t sequenceNumber = 4; sequenceNumber <= 6; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		Run(gateway, at(300), 1);
		std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
		Check("two requests for the old stream", requests.size(), size_t{2});
		if (requests.size() == 2)
		{
			Check("the first for all six", requests[0].MsgCount, uint16_t{6});
			Check("the second from where the grant stopped", requests[1].FromSeqNo, uint32_t{4});
			Check("for the three left", requests[1].MsgCount, uint16_t{3});
		}
		Check("six delivered, in order, once each", inOrder(delivered, firstUuid, 1, 6, 0) && delivered.size() == 6, true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::FromExchange.push_back(Sequence(3));   // now a gap of the current stream
		gateway.Poll();
		requests = SentRetransmitRequests();
		Check("a request under the current id", requests.size() == 1 && requests[0].LastUUID == gateway.Uuid() && requests[0].FromSeqNo == 1 && requests[0].MsgCount == 2, true);
		ScriptedConnection::FromExchange.push_back(Retransmission(gateway.Uuid(), 1, 2));
		ScriptedConnection::FromExchange.push_back(Business(gateway.Uuid(), 2));
		ScriptedConnection::FromExchange.push_back(Business(gateway.Uuid(), 1));
		drain(gateway);
		Check("the current stream's two delivered in order after", inOrder(delivered, gateway.Uuid(), 1, 2, 6) && delivered.size() == 8, true);
		Check("established again", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 19: A grant of nothing for the old stream ends that recovery alone: raised, the binding kept, Established.
	std::cout << "Previous session granted nothing:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("granted-nothing");
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 5)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 0));
		bool raised = false;
		try { Run(gateway, at(300), 1); } catch (const std::exception&) { raised = true; }
		Check("raised to the owner", raised, true);
		Check("the binding kept", gateway.IsSessionOpen(), true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("nothing owed", gateway.IsClientBehindExchangeInboundSeqNum(), false);
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 20: A refusal of the current stream's request still drops the binding, so the re-bind resyncs from a fresh acknowledgment.
	std::cout << "Current stream's request refused:\n";
	{
		ScriptedConnection::Reset();
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr);
		gateway.MaybeReconnect(0, at(0));
		ScriptedConnection::FromExchange.push_back(Sequence(4));
		gateway.Poll();
		Check("recovering", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Recovering));
		ScriptedConnection::FromExchange.push_back(RetransmitReject(0));
		bool raised = false;
		try { gateway.Poll(); } catch (const std::exception&) { raised = true; }
		Check("raised to the owner", raised, true);
		Check("disconnected", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Disconnected));
	}

	// Step 21: An owner that raises from its handler has still been given the message: the replay carries on past it, nothing is delivered twice, and the recovery completes.
	std::cout << "Owner raises mid-replay:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("owner-raises");
		Delivered delivered;
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		const auto recorder = recorderFor(delivered);
		gateway.BusinessMessage = [&](const ILink3::FramedMessage& message)
		{
			recorder(message);
			if (delivered.back().second == 5)
				throw std::runtime_error("the owner's handler failed on 5");
		};
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 10)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 10));
		for (uint32_t sequenceNumber = 1; sequenceNumber <= 10; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		bool raised = false;
		try { Run(gateway, at(300), 1); } catch (const std::exception&) { raised = true; }
		Check("the handler's failure reached the top", raised, true);
		Check("the binding kept", gateway.IsSessionOpen(), true);
		Check("nothing more raised", drain(gateway), 0);
		Check("ten delivered, in order, once each", inOrder(delivered, firstUuid, 1, 10, 0) && delivered.size() == 10, true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 22: CME terminating the binding in the middle of the old stream's replay: the re-bind on the same id resumes the recovery from where the page left it, and asks only for the rest.
	std::cout << "Terminated mid-replay, resumed on the re-bind:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("terminated-mid-replay");
		Delivered delivered;
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 2600)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 2500));
		for (uint32_t sequenceNumber = 1; sequenceNumber <= 1000; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		ScriptedConnection::FromExchange.push_back(Terminate(0));
		bool raised = false;
		try { Run(gateway, at(300), 1); } catch (const std::exception&) { raised = true; }
		Check("the Terminate raised", raised, true);
		Check("disconnected", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Disconnected));
		Check("a thousand delivered before it", delivered.size(), size_t{1000});
		const uint64_t secondUuid = gateway.Uuid();
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {EstablishmentAck(ILink3::FTI::Primary, 1, secondUuid, 0)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1001, 1600));
		for (uint32_t sequenceNumber = 1001; sequenceNumber <= 2600; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		Run(gateway, at(600), 1);
		Check("bound again on the same id", gateway.IsSessionOpen() && gateway.Uuid() == secondUuid, true);
		const std::vector<ILink3::RetransmitRequest> requests = SentRetransmitRequests();
		Check("one request, for the rest", requests.size() == 1 && requests[0].LastUUID == firstUuid && requests[0].FromSeqNo == 1001 && requests[0].MsgCount == 1600, true);
		Check("all 2600 delivered, in order, once each", inOrder(delivered, firstUuid, 1, 2600, 0) && delivered.size() == 2600, true);
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 23: A second reset in the middle of a recovery: the just-forgotten session is the one to recover next, the older one's remainder is superseded, and the third id's acknowledgment naming nothing owed goes straight to Established.
	std::cout << "Forgotten again mid-recovery:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("double-reset");
		Delivered delivered;
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.BusinessMessage = recorderFor(delivered);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 100)}});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 100));
		for (uint32_t sequenceNumber = 1; sequenceNumber <= 50; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		ScriptedConnection::FromExchange.push_back(Terminate(2));
		bool raised = false;
		try { Run(gateway, at(300), 1); } catch (const std::exception&) { raised = true; }
		Check("the second reset raised", raised, true);
		const uint64_t secondUuid = gateway.Uuid();
		Check("fifty delivered before it", delivered.size(), size_t{50});
		ScriptedConnection::SentFrames.clear();
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, secondUuid, 0)}});
		Run(gateway, at(600), 1);
		Check("bound on a third id", gateway.IsSessionOpen() && gateway.Uuid() != secondUuid && gateway.Uuid() != firstUuid, true);
		Check("no request", SentRetransmitRequests().size(), size_t{0});
		Check("established", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		Check("nothing owed", gateway.IsClientBehindExchangeInboundSeqNum(), false);
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 24: While the old stream is being recovered the session is Recovering: a cancel may go, a new order may not; once it is whole, orders flow.
	std::cout << "Orders while recovering the previous session:\n";
	{
		ScriptedConnection::Reset();
		const std::filesystem::path sessionDirectory = newDirectory("orders-while-recovering");
		ScriptedConnection::Script.push_back(Accepting());
		Gateway gateway(config, 64, nullptr, false, sessionDirectory);
		gateway.MaybeReconnect(0, at(0));
		const uint64_t firstUuid = gateway.Uuid();
		forget(gateway);
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {NegotiationResponse(), EstablishmentAck(ILink3::FTI::Primary, 1, firstUuid, 5)}});
		Run(gateway, at(300), 1);   // the request goes out and nothing comes back: the drain waits out its three seconds
		Check("open but recovering", gateway.IsSessionOpen() && gateway.State() == ILink3::SessionState::Recovering, true);
		ScriptedConnection::Sent.clear();
		Check("a new order is refused", gateway.SendOrder(ILink3::NewOrderSingle{}), false);
		Check("a cancel goes", gateway.SendOrder(ILink3::OrderCancelRequest{}), true);
		Check("the cancel on the wire", Count(ScriptedConnection::Sent, "primary:516"), size_t{1});
		ScriptedConnection::FromExchange.push_back(Retransmission(firstUuid, 1, 5));
		for (uint32_t sequenceNumber = 1; sequenceNumber <= 5; ++sequenceNumber)
			ScriptedConnection::FromExchange.push_back(Business(firstUuid, sequenceNumber));
		drain(gateway);
		Check("established once the old stream is whole", static_cast<int>(gateway.State()), static_cast<int>(ILink3::SessionState::Established));
		ScriptedConnection::Sent.clear();
		Check("a new order goes now", gateway.SendOrder(ILink3::NewOrderSingle{}), true);
		Check("the order on the wire", Count(ScriptedConnection::Sent, "primary:514"), size_t{1});
		std::filesystem::remove_all(sessionDirectory);
	}

	// Step 25: What the owner's alerts read: the attempts counted, why the last failed, and nothing once bound.
	std::cout << "Attempts and failures for the owner:\n";
	{
		ScriptedConnection::Reset();
		Gateway gateway(config, 64, nullptr);
		Check("no attempt yet", gateway.AttemptCount(), uint32_t{0});
		gateway.MaybeReconnect(0, at(0));   // refused at the transport
		Check("one attempt", gateway.AttemptCount(), uint32_t{1});
		Check("unreachable, for the alert", gateway.LastAttemptFailure().find("unreachable") != std::string::npos, true);
		ScriptedConnection::Script.push_back(ScriptedAttempt{false, {}});   // accepted, then silent
		gateway.MaybeReconnect(0, at(NthAttemptStart(2)));
		Check("two attempts", gateway.AttemptCount(), uint32_t{2});
		Check("silence, for the alert", gateway.LastAttemptFailure(), std::string("no answer to Negotiate on the primary address"));
		ScriptedConnection::Script.push_back(Accepting());
		gateway.MaybeReconnect(0, at(NthAttemptStart(3)));
		Check("bound on the third", gateway.IsSessionOpen() && gateway.AttemptCount() == 3, true);
		Check("no failure once bound", gateway.LastAttemptFailure().empty(), true);
	}

	std::cout << (g_failures == 0 ? "\nALL PASSED\n" : "\n" + std::to_string(g_failures) + " FAILED\n");
	return g_failures == 0 ? 0 : 1;
}
