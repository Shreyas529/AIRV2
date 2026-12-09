#ifndef YSB_EXT_DELAY_TPARTIALAGG_HPP_
#define YSB_EXT_DELAY_TPARTIALAGG_HPP_

#include "TVertex.hpp"

// merges records of the same (sender, window) within one message (Section "Merging headers"),
// counts their KV rows and routes each window to its owner rank w % worldSize
class TPartialAgg : public TVertex {
public:
	TPartialAgg(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "partial") {}
	void process(Message* m) override;
};

#endif
