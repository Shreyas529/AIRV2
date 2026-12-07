#ifndef YSB_EXT_DELAY_TFILTER_HPP_
#define YSB_EXT_DELAY_TFILTER_HPP_

#include "TVertex.hpp"

// keeps clicks; a filtered-out event still sends its header (mass-keeping)
class TFilter : public TVertex {
public:
	TFilter(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "filter") {}
	void process(Message* m) override;
};

#endif
