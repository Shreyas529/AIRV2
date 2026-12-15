#ifndef YSB_EXT_DELAY_ROWS_HPP_
#define YSB_EXT_DELAY_ROWS_HPP_

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <map>
#include <string>
#include <vector>

// map output: campaign key, kind, event time
struct KV {
	int64_t key;
	int64_t kind;
	int64_t ts;
};

// aggregate row: count and latest event time per (key, kind)
struct Agg {
	int64_t key;
	int64_t kind;
	int64_t count;
	int64_t maxTs;
};

// the results.tsv columns after the window, for one collector row
inline std::string tsvLine(const Agg& a) {
	return std::to_string(a.key) + '\t' + std::to_string(a.kind) + '\t' + std::to_string(a.count) + '\t' + std::to_string(a.maxTs);
}

typedef std::map<std::pair<int64_t, int64_t>, std::pair<int64_t, int64_t>> AggTable; // (key, kind) -> (count, maxTs)

inline void addRows(AggTable& t, const char* rows, int n) {
	for (int i = 0; i < n; i++) {
		Agg a;
		memcpy(&a, rows + i * sizeof(Agg), sizeof(Agg));
		auto& v = t[std::make_pair(a.key, a.kind)];
		v.first += a.count;
		v.second = std::max(v.second, a.maxTs);
	}
}

inline std::vector<Agg> toRows(const AggTable& t) {
	std::vector<Agg> rows;
	for (auto& it : t)
		rows.push_back(Agg{it.first.first, it.first.second, it.second.first, it.second.second});
	return rows;
}

#endif
