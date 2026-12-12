#ifndef YSB_EXT_DELAY_TSPLIT_HPP_
#define YSB_EXT_DELAY_TSPLIT_HPP_

#include "Rows.hpp"
#include "TVertex.hpp"

// predicate split on event type, branches reach different generators: each branch gets a copy of the header
// (Table 1); branch 0 carries the click payload, branch 1 the view payload
class TSplit : public TVertex {
public:
	TSplit(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "split") {}
	void process(Message* m) override;
};

#endif
