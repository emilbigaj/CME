#pragma once

// Persistent session identity for one gateway connection: the week's session id and both
// sequence counters, memory-mapped from a small file so hot-path updates are plain stores
// into a shared page — no system call, and the values survive a process restart.
//
// The page is mapped from tmpfs, not from the disk file: a disk-backed page is cleaned by the
// kernel's write-back every 30 seconds, and the next store into it takes a page fault that opens
// a journal transaction — 15 µs inside the order send, measured. A tmpfs page is never written
// back. The disk file is a mirror of the page, written when the store closes, and seeds the page
// after a reboot (a process restart, or a restart after a crash, finds the page itself still there).
//
// CME reuses one session id per trading week (starting Sunday 16:00 Chicago) across reconnects
// so the sequenced streams continue and missed messages recover; a fresh id belongs only at the
// weekly reset or when this state is lost. A machine that goes down without the store closing
// comes back with a stale mirror, and the session it describes is one CME no longer knows: the
// gateway then starts the week over, the same path as any lost state.
//
// Files: <root>/CME/<Environment>/Session/MSGW_<id>.state (the mirror), /dev/shm/HFT_<that path with / as _> (the page)
//
// Beside it, the week's party registration: the id the service gateway acknowledged for the
// parties every order references, with the week and a fingerprint of the parties it was made for.
// CME keeps a registration until the weekly reset, so a restart reuses it rather than registering
// again — the service gateway is only needed once a week, or when the parties change.
//
// File: <root>/CME/<Environment>/Session/PartyDetails.state

#include "ILink3Config.hpp"   // ILink3::Environment

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <stdexcept>
#include <string>

#include <magic_enum.hpp>   // enum -> name for the environment

namespace ILink3
{

// The mapped state itself. A zeroed page (a brand-new file) reads as "no session yet". The previous
// session's fields are the stream to recover before this session's own: CME keeps the week's messages
// under every id it used, so what a forgotten session still owed us is replayed under the next id.
struct StoredSession
{
	uint64_t Uuid = 0;                      // this week's session id; 0 = none started
	uint32_t OutboundSeqNo = 0;             // next business message number we will send
	uint32_t InboundSeqNo = 0;              // next business message number we expect from CME
	uint32_t Negotiated = 0;                // 1 once CME confirmed the Negotiate for this id
	int64_t WeekStartSeconds = 0;           // the trading week this state belongs to
	uint64_t PreviousUuid = 0;              // the session before this one (0 is CME's default id, under which it publishes before the week's first binding)
	uint32_t PreviousInboundSeqNo = 0;      // the next number we were owed under it; 0 = no previous session remembered
	uint32_t PreviousExchangeNextSeqNo = 0; // one past the last number CME sent under it, once its ack said; above the inbound number, its recovery is still owed
};

class SessionStore
{
	StoredSession* _state = nullptr;
	int _fd = -1;         // the page on tmpfs
	int _mirrorFd = -1;   // the disk mirror

public:
	SessionStore() = default;
	SessionStore(const SessionStore&) = delete;
	SessionStore& operator=(const SessionStore&) = delete;

	// The conventional directory for an environment's session files.
	static std::filesystem::path GetDirectoryPath(ILink3::Environment environment)
	{
		return GetEnvironmentDirectoryPath(environment) / "Session";
	}

	// Map the segment's state page on tmpfs, seeding it from the disk mirror when the page is not there (first run, or after a reboot); a fresh page is zeroed.
	void Open(const std::filesystem::path& directory, int32_t marketSegmentId)
	{
		static_assert(sizeof(StoredSession) <= 4096);
		const std::filesystem::path mirrorPath = directory / ("MSGW_" + std::to_string(marketSegmentId) + ".state");
		std::string pageName = "HFT_" + mirrorPath.string();
		std::replace(pageName.begin(), pageName.end(), '/', '_');
		const std::filesystem::path pagePath = std::filesystem::path("/dev/shm") / pageName;

		// Step 1: The mirror: created when absent, kept open for the copies.
		std::filesystem::create_directories(directory);
		_mirrorFd = ::open(mirrorPath.c_str(), O_RDWR | O_CREAT, 0644);
		if (_mirrorFd < 0)
			throw std::runtime_error("SessionStore: cannot open " + mirrorPath.string());

		// Step 2: The page: seeded from the mirror when it does not exist yet, so a reboot resumes from the last copy.
		const bool seed = !std::filesystem::exists(pagePath);
		_state = static_cast<StoredSession*>(MapStatePage(pagePath, _fd));
		if (seed)
		{
			StoredSession mirrored{};
			if (::pread(_mirrorFd, &mirrored, sizeof(mirrored), 0) == static_cast<ssize_t>(sizeof(mirrored)))
				*_state = mirrored;
		}
	}

	// Copy the page to the mirror: on close, never from the thread that trades.
	void Mirror()
	{
		if (_state == nullptr || _mirrorFd < 0)
			return;
		const StoredSession snapshot = *_state;   // plain aligned loads of what the owning thread stores: never torn
		[[maybe_unused]] const ssize_t written = ::pwrite(_mirrorFd, &snapshot, sizeof(snapshot), 0);
	}

	// Map one page of a state file shared, creating the file (zeroed) when absent, so every update lands in the file-backed page directly; the descriptor stays open with the mapping.
	static void* MapStatePage(const std::filesystem::path& filePath, int& fd)
	{
		// Step 1: Make sure the directory exists and open (or create) the file.
		std::filesystem::create_directories(filePath.parent_path());
		fd = ::open(filePath.c_str(), O_RDWR | O_CREAT, 0644);
		if (fd < 0)
			throw std::runtime_error("SessionStore: cannot open " + filePath.string());

		// Step 2: Size it to one page; a fresh file arrives zero-filled.
		if (::ftruncate(fd, 4096) != 0)
		{
			::close(fd);
			fd = -1;
			throw std::runtime_error("SessionStore: cannot size " + filePath.string());
		}

		// Step 3: Map it shared.
		void* mapped = ::mmap(nullptr, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
		if (mapped == MAP_FAILED)
		{
			::close(fd);
			fd = -1;
			throw std::runtime_error("SessionStore: cannot map " + filePath.string());
		}
		return mapped;
	}

	// True once a file is mapped; everything else requires it.
	bool IsOpen() const { return _state != nullptr; }

	// The live state, written in place.
	StoredSession& State() { return *_state; }

	// True when the stored state belongs to the current trading week.
	bool IsSameWeek() const { return _state->WeekStartSeconds == CurrentWeekStartSeconds(); }

	// Start a fresh session id with both streams at 1. Within the week the previous session's stream, if one is remembered, is kept to recover from; a new week starts from CME's default stream (id 0, nothing delivered), under which it publishes for us before the week's first binding.
	void BeginWeek(uint64_t uuid)
	{
		const bool sameWeek = IsSameWeek();
		const StoredSession before = *_state;
		*_state = StoredSession{};
		_state->Uuid = uuid;
		_state->OutboundSeqNo = 1;
		_state->InboundSeqNo = 1;
		_state->WeekStartSeconds = CurrentWeekStartSeconds();
		_state->PreviousUuid = sameWeek ? before.PreviousUuid : 0;
		_state->PreviousInboundSeqNo = sameWeek ? before.PreviousInboundSeqNo : 1;
		_state->PreviousExchangeNextSeqNo = sameWeek ? before.PreviousExchangeNextSeqNo : 1;
	}

	// CME no longer recognizes the stored session: forget it, keeping its id and the next number owed under it as the stream to recover before the next session's own.
	void Forget()
	{
		const StoredSession forgotten = *_state;
		*_state = StoredSession{};
		_state->WeekStartSeconds = forgotten.WeekStartSeconds;
		_state->PreviousUuid = forgotten.Uuid;
		_state->PreviousInboundSeqNo = forgotten.InboundSeqNo;
		_state->PreviousExchangeNextSeqNo = forgotten.InboundSeqNo;
	}

	// Forget the stored session entirely, previous stream included.
	void Clear() { *_state = StoredSession{}; }

	// When the current trading week began: the most recent Sunday 16:00 in Chicago.
	static int64_t CurrentWeekStartSeconds()
	{
		// Step 1: The current wall clock in Chicago.
		const std::chrono::time_zone* chicago = std::chrono::locate_zone("America/Chicago");
		const auto localNow = chicago->to_local(std::chrono::system_clock::now());

		// Step 2: Walk back to this week's Sunday 16:00; earlier than that means the Sunday before.
		const auto today = std::chrono::floor<std::chrono::days>(localNow);
		const std::chrono::weekday weekday{today};
		auto weekStart = today - std::chrono::days{weekday.c_encoding()} + std::chrono::hours{16};
		if (localNow < weekStart)
			weekStart -= std::chrono::days{7};

		// Step 3: Return it on the system clock, immune to local-time ambiguity.
		return std::chrono::duration_cast<std::chrono::seconds>( chicago->to_sys(weekStart).time_since_epoch()).count();
	}

	// Unmap and close on destruction.
	~SessionStore()
	{
		Mirror();
		if (_state != nullptr)
			::munmap(_state, 4096);
		if (_fd >= 0)
			::close(_fd);
		if (_mirrorFd >= 0)
			::close(_mirrorFd);
	}
};

// The week's party registration as stored. A zeroed page reads as "none".
struct StoredPartyRegistration
{
	uint64_t PartyDetailsListId = 0;   // the id the service gateway acknowledged; 0 = none
	uint64_t PartiesFingerprint = 0;   // a hash of the parties it registered: different parties need a new registration
	int64_t WeekStartSeconds = 0;      // the trading week it belongs to
	int64_t RegisteredAtNanos = 0;     // when the service gateway acknowledged it: a reset CME made since then (its Saturday window, its week roll) has wiped it
};

// The registration file beside the session files: reusable while it is this week's and for these parties.
class PartyRegistrationStore
{
	StoredPartyRegistration* _state = nullptr;
	int _fd = -1;

public:
	PartyRegistrationStore() = default;
	PartyRegistrationStore(const PartyRegistrationStore&) = delete;
	PartyRegistrationStore& operator=(const PartyRegistrationStore&) = delete;

	void Open(const std::filesystem::path& directory)
	{
		static_assert(sizeof(StoredPartyRegistration) <= 4096);
		_state = static_cast<StoredPartyRegistration*>(SessionStore::MapStatePage(directory / "PartyDetails.state", _fd));
	}

	bool IsOpen() const { return _state != nullptr; }

	const StoredPartyRegistration& State() const { return *_state; }

	// True when the stored registration can serve now: made this trading week, for exactly these parties.
	bool IsValid(uint64_t partiesFingerprint) const
	{
		return _state->PartyDetailsListId != 0 && _state->PartiesFingerprint == partiesFingerprint && _state->WeekStartSeconds == SessionStore::CurrentWeekStartSeconds();
	}

	// Keep an acknowledged registration for the rest of the week, stamped with when it was made.
	void Store(uint64_t partyDetailsListId, uint64_t partiesFingerprint)
	{
		_state->PartyDetailsListId = partyDetailsListId;
		_state->PartiesFingerprint = partiesFingerprint;
		_state->WeekStartSeconds = SessionStore::CurrentWeekStartSeconds();
		_state->RegisteredAtNanos = Tools::Timestamp::UtcNow().NanosSinceEpoch;
	}

	// When the stored registration was made; zero when there is none.
	Tools::Timestamp RegisteredAt() const { return Tools::Timestamp(_state->RegisteredAtNanos); }

	// Forget it (CME no longer honours it): the next start registers again.
	void Clear() { *_state = StoredPartyRegistration{}; }

	~PartyRegistrationStore()
	{
		if (_state != nullptr)
			::munmap(_state, 4096);
		if (_fd >= 0)
			::close(_fd);
	}
};

} // namespace ILink3
