#ifndef YSB_EXT_DELAY_TPARTIALAGG_HPP_
#define YSB_EXT_DELAY_TPARTIALAGG_HPP_

#include <map>

#include "Rows.hpp"
#include "TVertex.hpp"
#include "Tracker.hpp"

// merges records of the same (sender, window) within one message (Section "Merging headers"),
// counts their KV rows and routes each window to its owner rank w % worldSize
class TPartialAgg : public TVertex {
public:
	TPartialAgg(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "partial") {}
	void process(Message* m) override;

protected:
	struct Group {
		Sum sum;
		int64_t den = OPEN;
		int64_t pt = -1;
		AggTable rows;
	};
	typedef std::map<std::pair<int32_t, int64_t>, Group> Groups; // (sender, window): merged headers and payload
	// one record per group to the sink of its window
	void emit(Groups& groups);
};

#endif
