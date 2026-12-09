#include "Config.hpp"

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <unordered_map>

using namespace std;

static string trim(const string& s) {
	size_t b = s.find_first_not_of(" \t\r\n"), e = s.find_last_not_of(" \t\r\n");
	return b == string::npos ? "" : s.substr(b, e - b + 1);
}

[[noreturn]] static void fail(const string& why) {
	cerr << "CONFIG ERROR: " << why << endl;
	exit(2);
}

Config Config::load(const string& file) {
	ifstream in(file);
	if (!in)
		fail("cannot open " + file);
	unordered_map<string, string> kv;
	for (string line; getline(in, line);) {
		line = trim(line);
		if (line.empty() || line[0] == '#' || line.find('=') == string::npos)
			continue;
		size_t eq = line.find('=');
		kv[trim(line.substr(0, eq))] = trim(line.substr(eq + 1));
	}
	auto str = [&](const char* k, const char* def) -> string {
		auto it = kv.find(k);
		if (it != kv.end())
			return it->second;
		if (!def)
			fail(string("missing ") + k + " in " + file);
		return def;
	};
	auto num = [&](const char* k, const char* def) { return atol(str(k, def).c_str()); };
	auto dbl = [&](const char* k, const char* def) { return atof(str(k, def).c_str()); };

	Config c;
	c.dataFile = str("DATA_FILE", nullptr);
	c.mappingFile = str("MAPPING_FILE", "../data/YSB_data/mapping_10000.txt");
	c.outDir = str("OUT_DIR", "Data");
	c.startMs = num("START_MS", nullptr);
	c.lastEventMs = num("LAST_EVENT_MS", nullptr);
	c.windowMs = num("WINDOW_MS", "10000");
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
	c.debug = num("DEBUG", "0") != 0;

	if (c.windowMs <= 0 || c.startMs < 0 || c.lastEventMs < c.startMs || c.bMs < 0 || c.tauMs <= 0 || c.pMs <= 0
			|| c.readBatch < 1 || c.batchSize < 1 || c.adwinWarmup < 1 || c.adwinL <= 0 || c.adwinL > 1
			|| c.adwinDDelta <= 0 || c.adwinDDelta > 1 || c.adwinBuckets < 1
			|| (c.watermark != "boo" && c.watermark != "adwin") || (c.adwinInput != "lag" && c.adwinInput != "ingestion")
			|| c.delayMs < 0 || (c.delayMode != "fixed" && c.delayMode != "random")
			|| (c.release != "apt" && c.release != "ordered"))
		fail("configuration value out of range in " + file);
	return c;
}

long Config::clock() const { return startMs + (nowMs() - wall0); }

int64_t nowMs() {
	return chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
}
