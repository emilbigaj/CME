cmake_minimum_required (VERSION 3.25)
project ("CME")

# Force C++23 globally for all CME targets (HFT subproject pins itself to C++20)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# -Wshadow and -Wconversion are lifesavers for math/logic bugs
add_compile_options(
	-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Werror
	-fno-strict-aliasing
	-fPIC
	-Wno-missing-braces
	-Wodr
	$<$<CONFIG:Release>:-O3>
	$<$<CONFIG:Release>:-march=native>
	$<$<CONFIG:Debug>:-g>
)

# Pull in the HFT library (ToolsLib, SocketLib, DataLib, ExecutionLib, ProviderLib, StrategyLib).
# Lives side-by-side with this repo: ~/cpp/HFT next to ~/cpp/CME.
add_subdirectory ("${CMAKE_CURRENT_SOURCE_DIR}/../HFT" "${CMAKE_BINARY_DIR}/HFT")

# CME connectivity built on top of HFT. iLink3 (order entry) first, MDP3 (market data) next.
# Schema holds the generated SBE structs (SchemaLib); protocol libs link it.
add_subdirectory ("Schema")
add_subdirectory ("ILink3")

# SecDef loads the CME security-definition file into the HFT instrument headers.
add_subdirectory ("SecDef")

# Server composes iLink3 + SecDef into the HFT trading-server seam strategies connect to.
add_subdirectory ("Server")

# MDP3 receives CME market data (channel configuration, multicast feeds, book building).
add_subdirectory ("MDP3")

# AuditTrail renders a day's iLink3 wire logs as CME's front-end audit trail CSV (Rule 536.B).
add_subdirectory ("AuditTrail")

# The default build — the editor's Build button, a bare `cmake --build` — is what production runs:
# the libraries, CmeServer and the AuditTrail tool. The test and certification programs stay out of
# it and are built by purpose through the aggregate targets at the end of this file (each also a
# build preset): Production, OfflineTests, NewReleaseTests, CertTests — or one program by its name.
# All test executables (each links the libraries it exercises). Added last so every target above
# is in scope.
add_subdirectory ("Tests" EXCLUDE_FROM_ALL)

# AutoCert+ certification programs: one executable per portal test, driven live against Cert.
add_subdirectory ("Cert" EXCLUDE_FROM_ALL)

# The test programs that live beside their modules and the HFT library's own leave the default build with the rest.
set_target_properties(ILink3Tests SchemaTests ToolsTests SocketTests DataTests ExecutionTests ProviderTests Strategy PROPERTIES EXCLUDE_FROM_ALL TRUE)

# One target per purpose. Offline programs run on files and recordings alone; New Release programs
# need a live gateway, a feed or the machine's adapters; the certification programs are CME's
# AutoCert+ scripts. A test program sorted into neither list fails the configure, so none is forgotten.
add_custom_target(Production DEPENDS CmeServer AuditTrail)
set(cmeOfflineTests HmacTests ILink3DumpParty SecDefTests RouterSpreadTests MassStatusTests AuditTrailTests TickDivisionTests LookupBench QueueTrackerTests QueueReplay BookReplay MarketByOrderReplay OrderTableTests OrderSeedTests OrderBuiltBooksTests PartyRegistration FeedArbitratorTests ScheduleTests MsgwConfigTests GatewayPolicyTests GatewayHelperTests SessionStoreTests FrontMonthsTests BookStatusTests TransmitStampTests BookTradeTests)
set(cmeNewReleaseTests ILink3Logon ILink3Gateway ILink3Order ILink3Router CmeServerTests Mdp3Probe Mdp3Dump Mdp3Book Mdp3SecDef ZfProbe ZfTcp EfViProbe Mdp3Arb Mdp3Latency AdapterClock MsgwStatus PreviousSessionTests ExchangeRatesTests)
get_directory_property(cmeTestTargets DIRECTORY Tests BUILDSYSTEM_TARGETS)
foreach(testTarget IN LISTS cmeTestTargets)
	if(NOT testTarget IN_LIST cmeOfflineTests AND NOT testTarget IN_LIST cmeNewReleaseTests)
		message(FATAL_ERROR "Tests/${testTarget} is in neither cmeOfflineTests nor cmeNewReleaseTests; sort it into one")
	endif()
endforeach()
add_custom_target(OfflineTests DEPENDS ${cmeOfflineTests} ILink3Tests SchemaTests ToolsTests SocketTests DataTests ExecutionTests ProviderTests)
add_custom_target(NewReleaseTests DEPENDS ${cmeNewReleaseTests})
get_directory_property(cmeCertTargets DIRECTORY Cert BUILDSYSTEM_TARGETS)
add_custom_target(CertTests DEPENDS ${cmeCertTargets})
