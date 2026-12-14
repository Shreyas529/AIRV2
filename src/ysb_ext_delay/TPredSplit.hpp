#ifndef YSB_EXT_DELAY_TPREDSPLIT_HPP_
#define YSB_EXT_DELAY_TPREDSPLIT_HPP_

#include "Rows.hpp"
#include "TVertex.hpp"

// one branch per query predicate (QUERY_PREDICATES, an event type each), all branches reach the same sink: the
// numerator is split into one part per branch (Table 1); the branches whose predicate holds also get the event
class TPredSplit : public TVertex {
public:
	TPredSplit(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "split") {}
	void process(Message* m) override;
};

#endif
