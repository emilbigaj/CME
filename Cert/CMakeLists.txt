# AutoCert+ certification programs: one executable per portal test, each running its whole
# scripted scenario against the Cert environment through the production MarketSegmentGateway
# (click START TEST in the portal, then run the matching program). CertProgram.hpp is the shared
# shell; CertOrders.hpp adds instrument lookup, party pre-registration, and the shared
# gap-and-recovery order scenario.

# Session-layer tests (no orders): logon choreography, session resume, keep-alive policing.
add_executable(PrimaryGatewayConnectionEnforcement "PrimaryGatewayConnectionEnforcement.cpp")
target_link_libraries(PrimaryGatewayConnectionEnforcement PRIVATE ILink3Lib)

add_executable(BeginningOfWeekLogon "BeginningOfWeekLogon.cpp")
target_link_libraries(BeginningOfWeekLogon PRIVATE ILink3Lib)

add_executable(ReSettingUuid "ReSettingUuid.cpp")
target_link_libraries(ReSettingUuid PRIVATE ILink3Lib)

add_executable(VerifySequenceKeepAliveLapsing "VerifySequenceKeepAliveLapsing.cpp")
target_link_libraries(VerifySequenceKeepAliveLapsing PRIVATE ILink3Lib)

# Order tests (need the staged secdef for the portal-locked instrument).
add_executable(MidWeekConnectionBindingWithoutInitialization "MidWeekConnectionBindingWithoutInitialization.cpp")
target_link_libraries(MidWeekConnectionBindingWithoutInitialization PRIVATE ILink3Lib SecDefLib)

add_executable(ProcessingMessageGapsOver2500 "ProcessingMessageGapsOver2500.cpp")
target_link_libraries(ProcessingMessageGapsOver2500 PRIVATE ILink3Lib SecDefLib)

add_executable(ReceivingAndProcessingMultipleGaps "ReceivingAndProcessingMultipleGaps.cpp")
target_link_libraries(ReceivingAndProcessingMultipleGaps PRIVATE ILink3Lib SecDefLib)

add_executable(BiDirectionalGapSequenceGapFill "BiDirectionalGapSequenceGapFill.cpp")
target_link_libraries(BiDirectionalGapSequenceGapFill PRIVATE ILink3Lib SecDefLib)

add_executable(ProcessRealTimeDuringResend "ProcessRealTimeDuringResend.cpp")
target_link_libraries(ProcessRealTimeDuringResend PRIVATE ILink3Lib SecDefLib)

add_executable(ProcessRealTimeFakDuringResend "ProcessRealTimeFakDuringResend.cpp")
target_link_libraries(ProcessRealTimeFakDuringResend PRIVATE ILink3Lib SecDefLib)

add_executable(OutrightCompleteOrderTest "OutrightCompleteOrderTest.cpp")
target_link_libraries(OutrightCompleteOrderTest PRIVATE ILink3Lib SecDefLib)

add_executable(SpreadCompleteOrderTest "SpreadCompleteOrderTest.cpp")
target_link_libraries(SpreadCompleteOrderTest PRIVATE ILink3Lib SecDefLib)

add_executable(FakOrderTest "FakOrderTest.cpp")
target_link_libraries(FakOrderTest PRIVATE ILink3Lib SecDefLib)

add_executable(MultipleCancelReplace "MultipleCancelReplace.cpp")
target_link_libraries(MultipleCancelReplace PRIVATE ILink3Lib SecDefLib)

add_executable(CancelReplaceWithIfm "CancelReplaceWithIfm.cpp")
target_link_libraries(CancelReplaceWithIfm PRIVATE ILink3Lib SecDefLib)

add_executable(ManualOrderIndicator "ManualOrderIndicator.cpp")
target_link_libraries(ManualOrderIndicator PRIVATE ILink3Lib SecDefLib)

add_executable(ProcessingRejects "ProcessingRejects.cpp")
target_link_libraries(ProcessingRejects PRIVATE ILink3Lib SecDefLib)

add_executable(OrderMassActionBySegment "OrderMassActionBySegment.cpp")
target_link_libraries(OrderMassActionBySegment PRIVATE ILink3Lib SecDefLib)

add_executable(MassOrderStatusBySegment "MassOrderStatusBySegment.cpp")
target_link_libraries(MassOrderStatusBySegment PRIVATE ILink3Lib SecDefLib)

add_executable(PartyPreRegistration "PartyPreRegistration.cpp")
target_link_libraries(PartyPreRegistration PRIVATE ILink3Lib SecDefLib)

# Window-bound: only during a New Release Weekly Failover Testing Window (the venue kills the primary).
add_executable(MsgwFailoverBindingWithoutInitialization "MsgwFailoverBindingWithoutInitialization.cpp")
target_link_libraries(MsgwFailoverBindingWithoutInitialization PRIVATE ILink3Lib SecDefLib)

add_executable(OrderCancelReplaceWithoutOrderId "OrderCancelReplaceWithoutOrderId.cpp")
target_link_libraries(OrderCancelReplaceWithoutOrderId PRIVATE ILink3Lib SecDefLib)

add_executable(OrderCancelWithoutOrderId "OrderCancelWithoutOrderId.cpp")
target_link_libraries(OrderCancelWithoutOrderId PRIVATE ILink3Lib SecDefLib)

# Audit trail suite: the same scripted order flows, judged by the day's audit trail CSV, which each
# program renders from the wire logs when its scenario ends (CertAuditTrail.hpp is the shared shell).
add_executable(AuditTrailNewOrder "AuditTrailNewOrder.cpp")
target_link_libraries(AuditTrailNewOrder PRIVATE ServerLib AuditTrailLib)

add_executable(AuditTrailSpreadOrder "AuditTrailSpreadOrder.cpp")
target_link_libraries(AuditTrailSpreadOrder PRIVATE ServerLib AuditTrailLib)

add_executable(AuditTrailFillAndKill "AuditTrailFillAndKill.cpp")
target_link_libraries(AuditTrailFillAndKill PRIVATE ServerLib AuditTrailLib)

add_executable(AuditTrailOrderModification "AuditTrailOrderModification.cpp")
target_link_libraries(AuditTrailOrderModification PRIVATE ServerLib AuditTrailLib)

add_executable(AuditTrailMassOrderCancel "AuditTrailMassOrderCancel.cpp")
target_link_libraries(AuditTrailMassOrderCancel PRIVATE ServerLib AuditTrailLib)

add_executable(AuditTrailPartyDetails "AuditTrailPartyDetails.cpp")
target_link_libraries(AuditTrailPartyDetails PRIVATE ServerLib AuditTrailLib)
