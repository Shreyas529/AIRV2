#include "Tagging.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mpi.h>

#include "../communication/Message.hpp"

[[noreturn]] void tagAbort(const char* why) {
	cerr << "TAGGING ABORT: " << why << endl;
	MPI_Abort(MPI_COMM_WORLD, 2);
	abort();
}


static string trim(const string& s) {
	size_t b = s.find_first_not_of(" \t\r\n"), e = s.find_last_not_of(" \t\r\n");
	return b == string::npos ? "" : s.substr(b, e - b + 1);
}

Config& Config::get() {
	static Config c;
	static bool loaded = false;
	if (loaded)
		return c;
	loaded = true;

	const char* path = getenv("AIR_ENV");
	string file = path ? path : "tagging.env";
	unordered_map<string, string> kv;
	ifstream in(file);
	for (string line; getline(in, line);) {
		line = trim(line);
		if (line.empty() || line[0] == '#' || line.find('=') == string::npos)
			continue;
		size_t eq = line.find('=');
		kv[trim(line.substr(0, eq))] = trim(line.substr(eq + 1));
	}
	auto str = [&](const char* k, const char* def) -> string {
		const char* env = getenv(k);
		if (env)
			return env;
		auto it = kv.find(k);
		if (it != kv.end())
			return it->second;
		if (!def) {
			cerr << "missing " << k << " in " << file << endl;
			tagAbort("configuration incomplete");
		}
		return def;
	};
	auto num = [&](const char* k, const char* def) { return atol(str(k, def).c_str()); };
	auto dbl = [&](const char* k, const char* def) { return atof(str(k, def).c_str()); };

	c.dataFile = str("DATA_FILE", nullptr);
	c.mappingFile = str("MAPPING_FILE", "../data/YSB_data/mapping_10000.txt");
	c.outDir = str("OUT_DIR", "Data");
	c.startMs = num("START_MS", nullptr);
	c.lastEventMs = num("LAST_EVENT_MS", nullptr);
	c.windowMs = num("WINDOW_MS", "10000");
	c.slideMs = num("SLIDE_MS", "0");
	c.watermark = str("WATERMARK", "boo");
	c.bMs = num("B_MS", "5000");
	c.tauMs = num("TAU_MS", "10000");
	c.pMs = num("P_MS", "100");
	c.readBatch = num("READ_BATCH", "1");
	c.batchSize = num("BATCH_SIZE", "1000");
	c.adwinInput = str("ADWIN_INPUT", "lag");
	c.adwinWarmup = num("ADWIN_WARMUP", "10000");
	c.adwinL = dbl("ADWIN_L", "1");
	c.adwinDDelta = dbl("ADWIN_DDELTA", "1");
	c.adwinBuckets = num("ADWIN_BUCKETS", "5");
	c.delayStage = str("DELAY_STAGE", "");
	c.delayMode = str("DELAY_MODE", "fixed");
	c.release = str("RELEASE", "apt");
	c.delayRank = num("DELAY_RANK", "0");
	c.delayMs = num("DELAY_MS", "0");

	if (c.windowMs <= 0 || c.slideMs < 0 || c.slideMs > c.windowMs || c.startMs < 0 || c.lastEventMs < c.startMs
			|| c.bMs < 0 || c.tauMs <= 0 || c.pMs <= 0 || c.readBatch < 1 || c.batchSize < 1
			|| c.adwinWarmup < 1 || c.adwinL <= 0 || c.adwinL > 1 || c.adwinDDelta <= 0 || c.adwinDDelta > 1
			|| c.adwinBuckets < 1 || (c.watermark != "boo" && c.watermark != "adwin")
			|| (c.adwinInput != "lag" && c.adwinInput != "ingestion") || c.delayMs < 0
			|| (c.delayMode != "fixed" && c.delayMode != "random") || (c.release != "apt" && c.release != "ordered"))
		tagAbort("configuration value out of range");
	return c;
}

long Config::firstWindow() const {
	return sliding() ? (startMs + slideMs - 1) / slideMs : startMs / windowMs;
}

long Config::lastWindow() const { return sliding() ? lastEventMs / slideMs : lastEventMs / windowMs; }

vector<long> Config::windowsOf(long ts) const {
	vector<long> ws;
	long lo = ts / windowMs, hi = lo;
	if (sliding()) { // window k covers [k*slide, k*slide + size)
		hi = ts / slideMs;
		lo = ts < windowMs ? 0 : (ts - windowMs) / slideMs + 1;
	}
	for (long k = max(lo, firstWindow()); k <= min(hi, lastWindow()); k++)
		ws.push_back(k);
	return ws;
}

u128 shl(u128 x, int k) {
	if (k < 0 || k >= 128 || (k > 0 && (x >> (128 - k)) != 0))
		tagAbort("numerator exceeds 128 bits");
	return x << k;
}

u128 add(u128 x, u128 y) {
	if (x + y < x)
		tagAbort("numerator exceeds 128 bits");
	return x + y;
}

void splitNumerator(uint64_t a, int e, int m, int i, uint64_t& ao, int& eo) {
	int p = 0;
	while ((1L << p) < m)
		p++;
	eo = e + p;
	ao = a;
	if (i == 0 && __builtin_mul_overflow(a, (uint64_t)((1L << p) - m + 1), &ao))
		tagAbort("numerator exceeds 64 bits");
	if (eo >= 128)
		tagAbort("numerator exceeds 128 bits");
}

void Sum::addNum(uint64_t a, int e) {
	if (e > E) {
		M = shl(M, e - E);
		E = e;
	}
	M = add(M, shl(a, E - e));
}

bool Tracker::add(const Header& h) {
	if (h.span != 0)
		tagAbort("a multi-window header reached a sink or generator");
	if (released.count(h.w)) {
		discarded++; // must not occur (Def. 4, Claim 1)
		return false;
	}
	SenderState& s = state[h.w][h.sender];
	s.sum.addNum(h.a, h.e);
	if (h.den != OPEN)
		s.D = h.den;
	if (!s.done && s.D != OPEN && s.sum.M == shl((u128)s.D, s.sum.E)) {
		s.done = true;
		if (++done[h.w] == expected) {
			released.insert(h.w);
			state.erase(h.w);
			done.erase(h.w);
			return true;
		}
	}
	return false;
}

vector<RecordView> parseRecords(const char* buf, int size, int rowBytes) {
	vector<RecordView> out;
	int n;
	memcpy(&n, buf, sizeof(int));
	int off = sizeof(int);
	for (int i = 0; i < n; i++) {
		RecordView r;
		memcpy(&r.h, buf + off, sizeof(Header));
		off += sizeof(Header);
		r.rows = buf + off;
		off += r.h.nrows * rowBytes;
		if (off > size)
			tagAbort("malformed message");
		out.push_back(r);
	}
	return out;
}

static void seal(Message* m, int count) { memcpy(m->buffer, &count, sizeof(int)); }

void Outbox::put(int channel, const Header& h, const void* rows, int rowBytes, vector<pair<int, Message*>>& ready) {
	int bytes = sizeof(Header) + h.nrows * rowBytes;
	if (bytes + (int)sizeof(int) > (int)MESSAGE_SIZE)
		tagAbort("record larger than a message");
	Slot& s = slots[channel];
	if (s.msg && s.msg->size + bytes > s.msg->capacity) {
		seal(s.msg, s.count);
		ready.push_back(make_pair(channel, s.msg));
		s.msg = nullptr;
	}
	if (!s.msg) {
		long cap = sizeof(int) + (long)batchSize * bytes;
		s.msg = new Message((int)max((long)bytes + (long)sizeof(int), min(cap, (long)MESSAGE_SIZE)));
		s.msg->size = sizeof(int);
		s.count = 0;
	}
	memcpy(s.msg->buffer + s.msg->size, &h, sizeof(Header));
	s.msg->size += sizeof(Header);
	if (h.nrows > 0) {
		memcpy(s.msg->buffer + s.msg->size, rows, h.nrows * rowBytes);
		s.msg->size += h.nrows * rowBytes;
	}
	if (++s.count >= batchSize) {
		seal(s.msg, s.count);
		ready.push_back(make_pair(channel, s.msg));
		s.msg = nullptr;
	}
}

void Outbox::takeAll(vector<pair<int, Message*>>& ready) {
	for (auto& it : slots)
		if (it.second.msg) {
			seal(it.second.msg, it.second.count);
			ready.push_back(make_pair(it.first, it.second.msg));
			it.second.msg = nullptr;
		}
}

long Config::sliceMs() const {
	long a = windowMs, b = slideMs;
	while (b) {
		long t = a % b;
		a = b;
		b = t;
	}
	return a;
}

long Config::clock() const { return startMs + (nowMs() - wall0); }

int64_t nowMs() {
	return chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
}
