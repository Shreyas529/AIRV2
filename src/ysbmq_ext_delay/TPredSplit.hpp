#ifndef YSBMQ_EXT_DELAY_TPREDSPLIT_HPP_
#define YSBMQ_EXT_DELAY_TPREDSPLIT_HPP_

#include "../ysb_ext_delay/Rows.hpp"
#include "../ysb_ext_delay/TVertex.hpp"

// one branch per query predicate (QUERY_PREDICATES, an event type each), all branches reach the same sink: the
// numerator is split into one part per branch (Table 1); the branches whose predicate holds also get the event
class TPredSplit : public TVertex {
public:
	TPredSplit(int tag, int rank, int worldSize, Config& cfg) : TVertex(tag, rank, worldSize, cfg, "split") {}
	void process(Message* m) override;
};

#endif
