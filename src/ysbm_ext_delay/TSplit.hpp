#ifndef YSBM_EXT_DELAY_TSPLIT_HPP_
#define YSBM_EXT_DELAY_TSPLIT_HPP_

#include "../ysb_ext_delay/Rows.hpp"
#include "../ysb_ext_delay/TVertex.hpp"

// predicate split on event type, branches reach different generators: each branch gets a copy of the header
// (Table 1); branch 0 carries the click payload, branch 1 the view payload
class TSplit : public TVertex {
public:
	TSplit(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "split") {}
	void process(Message* m) override;
};

#endif
