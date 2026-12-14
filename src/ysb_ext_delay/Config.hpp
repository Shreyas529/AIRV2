#ifndef YSB_EXT_DELAY_CONFIG_HPP_
#define YSB_EXT_DELAY_CONFIG_HPP_

#include <cstdint>
#include <string>
#include <vector>

// run settings for YSB-ext-delay, read once in main from the file given on the command line
struct Config {
	std::string dataFile, mappingFile, outDir, watermark, adwinInput, delayStage, delayMode, release;
	long startMs = 0, lastEventMs = 0, windowMs = 10000, bMs, tauMs, pMs, delayMs;
	int readBatch, batchSize, adwinWarmup, adwinBuckets, delayRank;
	double adwinL, adwinDDelta;
	bool debug = false; // DEBUG=1: console logs and the dropped/closes/releases TSVs
	long wall0 = 0; // wall ms at pt0, shared by all ranks
	long pt0 = 0; // smallest processing time in the input, shared by all ranks
	std::vector<long> queryWindowsMs; // QUERY_WINDOWS_MS: one tumbling window size per query (YSBMQ)
	std::vector<std::string> queryPredicates; // QUERY_PREDICATES: one event type per query (YSBMQP)
	bool multiWindow = false; // set by YSBMQ: window k of query q has the id k * queryCount + q
	long sliceMs = 0; // gcd of the window sizes (the window size for one query)

	// exits with code 2 on a missing or invalid value (MPI is not started yet)
	static Config load(const std::string& path);

	// tumbling windows: window k of query q covers [k*sizeOf(q), (k+1)*sizeOf(q)); one query unless multiWindow
	int queryCount() const { return multiWindow ? (int)queryWindowsMs.size() : 1; }
	long sizeOf(int q) const { return multiWindow ? queryWindowsMs[q] : windowMs; }
	long firstOf(int q) const { return startMs / sizeOf(q); }
	long lastOf(int q) const { return lastEventMs / sizeOf(q); }
	long endOf(int q, long k) const { return (k + 1) * sizeOf(q); }
	long windowOfSlice(int q, long s) const { return s / (sizeOf(q) / sliceMs); }
	long packed(int q, long k) const { return k * queryCount() + q; }
	int queryOf(long w) const { return (int)(w % queryCount()); }
	long indexOf(long w) const { return w / queryCount(); }
	int queryNo(long w) const { return multiWindow ? queryOf(w) + 1 : 0; } // the query column of the output files
	bool isLastWindow(long w) const { return indexOf(w) == lastOf(queryOf(w)); }
	std::vector<long> windowSequence() const; // every window id in the order Hewmeld releases: by window end, then query
	// results.tsv: the window column(s) of one row
	std::string windowCols(long w) const;

	// one query
	long firstWindow() const { return firstOf(0); }
	long lastWindow() const { return lastOf(0); }
	// the window of ts, or -1 if outside [firstWindow, lastWindow]
	long windowOf(long ts) const {
		long k = ts / windowMs;
		return k >= firstWindow() && k <= lastWindow() ? k : -1;
	}
	long clock() const; // processing time: pt0 + wall time since wall0
};

int64_t nowMs();

#endif
