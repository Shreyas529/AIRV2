#ifndef YSB_EXT_DELAY_CONFIG_HPP_
#define YSB_EXT_DELAY_CONFIG_HPP_

#include <cstdint>
#include <string>

// run settings for YSB-ext-delay, read once in main from the file given on the command line
struct Config {
	std::string dataFile, mappingFile, outDir, watermark, adwinInput, delayStage, delayMode, release;
	long startMs = 0, lastEventMs = 0, windowMs = 10000, bMs, tauMs, pMs, delayMs;
	int readBatch, batchSize, adwinWarmup, adwinBuckets, delayRank;
	double adwinL, adwinDDelta;
	bool debug = false; // DEBUG=1: console logs and the dropped/closes/releases TSVs
	long wall0 = 0; // wall ms at pt0, shared by all ranks
	long pt0 = 0; // smallest processing time in the input, shared by all ranks

	// exits with code 2 on a missing or invalid value (MPI is not started yet)
	static Config load(const std::string& path);

	// tumbling windows: window k covers [k*windowMs, (k+1)*windowMs)
	long firstWindow() const { return startMs / windowMs; }
	long lastWindow() const { return lastEventMs / windowMs; }
	long windowCount() const { return lastWindow() - firstWindow() + 1; }
	long windowEnd(long k) const { return (k + 1) * windowMs; }
	// the window of ts, or -1 if outside [firstWindow, lastWindow]
	long windowOf(long ts) const {
		long k = ts / windowMs;
		return k >= firstWindow() && k <= lastWindow() ? k : -1;
	}
	long clock() const; // processing time: pt0 + wall time since wall0
};

int64_t nowMs();

#endif
