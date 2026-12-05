#ifndef TAGGING_TAGGING_HPP_
#define TAGGING_TAGGING_HPP_

#include <cstdint>
#include <cstring>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using namespace std;

typedef unsigned __int128 u128;

static const int64_t OPEN = -1; // the open denominator ⊥

struct Config {
	string dataFile, mappingFile, outDir, watermark, adwinInput, delayStage, delayMode, release;
	long startMs, lastEventMs, windowMs, slideMs, bMs, tauMs, pMs, delayMs;
	int readBatch, batchSize, adwinWarmup, adwinBuckets, delayRank;
	double adwinL, adwinDDelta;
	long wall0 = 0; // wall ms at START_MS, shared by all ranks

	static Config& get();

	bool sliding() const { return slideMs > 0; }
	long firstWindow() const;
	long lastWindow() const;
	long windowCount() const { return lastWindow() - firstWindow() + 1; }
	long windowStart(long k) const { return sliding() ? k * slideMs : k * windowMs; }
	long windowEnd(long k) const { return windowStart(k) + windowMs; }
	long sliceMs() const; // gcd(size, slide); the window size for tumbling windows
	bool windowHasSlice(long k, long s) const {
		return s * sliceMs() >= windowStart(k) && (s + 1) * sliceMs() <= windowEnd(k);
	}
	vector<long> windowsOf(long ts) const; // windows in [firstWindow, lastWindow] containing ts
	long clock() const; // processing time: START_MS + wall time since wall0
};

struct Header {
	int32_t sender;
	int32_t e;
	uint64_t a;
	int64_t den;
	int64_t w;
	int32_t nrows;
	int32_t span; // the header also stands for windows w+1 .. w+span (same sender, tag and payload)
	int64_t pt; // processing time of the latest event this record accounts for; -1 if none
};

struct KV {
	int64_t key;
	int64_t kind;
	int64_t ts;
};

struct Agg {
	int64_t key;
	int64_t kind;
	int64_t count;
	int64_t maxTs;
};

[[noreturn]] void tagAbort(const char* why);
u128 shl(u128 x, int k);
u128 add(u128 x, u128 y);

// part i (0-based) of m parts of (a,e), Section 5.1
void splitNumerator(uint64_t a, int e, int m, int i, uint64_t& ao, int& eo);

// exact sum of numerators of one (sender, window), Algorithm 1 lines 6-8
struct Sum {
	u128 M = 0;
	int E = 0;
	void addNum(uint64_t a, int e);
};

struct SenderState {
	Sum sum;
	int64_t D = OPEN;
	bool done = false;
};

// Algorithm 1: completeness of each w over `expected` senders
class Tracker {
public:
	int expected;
	long discarded = 0;
	unordered_map<int64_t, unordered_map<int32_t, SenderState>> state;
	unordered_map<int64_t, int> done;
	unordered_set<int64_t> released;

	explicit Tracker(int expected) : expected(expected) {}
	bool isReleased(int64_t w) const { return released.count(w) > 0; }
	// true when this header completes w
	bool add(const Header& h);
};

struct RecordView {
	Header h;
	const char* rows;
};

vector<RecordView> parseRecords(const char* buf, int size, int rowBytes);

class Message;

// batches records per destination channel into Messages of [int count][records]
class Outbox {
public:
	struct Slot {
		Message* msg = nullptr;
		int count = 0;
	};
	unordered_map<int, Slot> slots;
	int batchSize;

	explicit Outbox(int batchSize) : batchSize(batchSize) {}
	// appends a record; Messages that are ready to send go to `ready` as (channel, Message)
	void put(int channel, const Header& h, const void* rows, int rowBytes, vector<pair<int, Message*>>& ready);
	void takeAll(vector<pair<int, Message*>>& ready);
};

int64_t nowMs();

#endif
