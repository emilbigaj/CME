project(AuditTrail)

# --- A. The Library (AuditTrailLib) ---
# STATIC with Empty.cpp so the header is compiled on every build (same trick as ILink3Lib).
add_library(AuditTrailLib STATIC
	"Empty.cpp"
	"AuditTrail.hpp"
)

# The wire log's layout and JSON shape come from ILink3Lib; the trade date's window from ServerLib's config.
target_link_libraries(AuditTrailLib PUBLIC ILink3Lib ServerLib)

# Anyone linking AuditTrailLib can #include "AuditTrail.hpp".
target_include_directories(AuditTrailLib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

# --- B. The program: one day's wire logs to CME's audit trail CSV ---
add_executable(AuditTrail "Main.cpp")
target_link_libraries(AuditTrail PRIVATE AuditTrailLib)
