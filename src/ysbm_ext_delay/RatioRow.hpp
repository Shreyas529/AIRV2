#ifndef YSBM_EXT_DELAY_RATIOROW_HPP_
#define YSBM_EXT_DELAY_RATIOROW_HPP_

#include <cstdint>
#include <cstdio>
#include <string>

// YSB* output row per campaign: click count, view count (0 counts as 1), their ratio, latest event time
struct RatioRow {
	int64_t key;
	int64_t clicks;
	int64_t views;
	double ratio;
	int64_t maxTs;
};

inline std::string tsvLine(const RatioRow& r) {
	char ratio[32];
	snprintf(ratio, sizeof ratio, "%.10g", r.ratio);
	return std::to_string(r.key) + '\t' + std::to_string(r.clicks) + '\t' + std::to_string(r.views) + '\t' + ratio + '\t' +
		   std::to_string(r.maxTs);
}

#endif
