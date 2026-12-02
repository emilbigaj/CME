#pragma once

// The shared shell of every certification program in this folder: the same arguments (settings
// file, market segment, wait before acting, then anything test-specific such as the portal's
// locked instrument), the settings load, and one wire logger flushed before exit. A test
// supplies only its scenario — the portal's scripted steps — so nothing here is repeated.
//
//   <program> [settings.json] [marketSegmentId=99] [waitSeconds=15] [test-specific args...]

#include "CmeLogger.hpp"
#include "ILink3Config.hpp"

#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

namespace Cert
{

// The settings file every program reads unless told otherwise.
inline constexpr const char* DefaultSettingsPath = "/mnt/S/CME/Cert/Config/ILink3.json";

// Print one portal step banner, so console output lines up with the test's numbered steps.
inline void Step(int number, const char* description)
{
	std::cout << "\n== step " << number << ": " << description << "\n";
}

// One test's scripted steps; returns the process exit code. The config arrives by value so a
// scenario can tune it (keep-alive pace above all); waitSeconds is the head start the portal
// needs between START TEST and the first action; extraArgs carry anything test-specific.
using Scenario = int (*)(ILink3::ILink3Config config, int32_t marketSegmentId, ILink3::CmeLoggerManager& loggerManager, ILink3::CmeLogger& logger, int waitSeconds, const std::vector<std::string>& extraArgs);

// Parse the arguments, load the settings, and run one scenario inside one wire logger.
inline int RunCertProgram(int argc, char** argv, Scenario scenario)
{
	// Step 1: Read the command-line arguments (settings file, which segment, the head start, the rest).
	const std::string configPath = argc > 1 ? argv[1] : DefaultSettingsPath;
	const int32_t marketSegmentId = argc > 2 ? std::stoi(argv[2]) : 99;
	const int waitSeconds = argc > 3 ? std::stoi(argv[3]) : 15;
	std::vector<std::string> extraArgs;
	for (int i = 4; i < argc; ++i)
		extraArgs.emplace_back(argv[i]);

	try
	{
		// Step 2: Load the settings.
		ILink3::ILink3Config config = ILink3::ILink3Config::Load(configPath);

		// Step 3: Start the wire logger, run the scenario, and flush the evidence before exiting.
		ILink3::CmeLoggerManager loggerManager;
		ILink3::CmeLogger& logger = loggerManager.NewLogger(config.Environment, marketSegmentId);
		loggerManager.Start();
		std::cout << "Logging to " << logger.GetDirectoryPath().string() << "\n";
		const int result = scenario(config, marketSegmentId, loggerManager, logger, waitSeconds, extraArgs);
		loggerManager.Stop();
		if (logger.DroppedCount() > 0)
			std::cout << "WARNING: logger dropped " << logger.DroppedCount() << " entries\n";
		return result;
	}
	catch (const std::exception& exception)
	{
		std::cerr << "ERROR: " << exception.what() << "\n";
		return 1;
	}
}

} // namespace Cert
