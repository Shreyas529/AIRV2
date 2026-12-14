#ifndef YSB_EXT_DELAY_YSBMQPEXTDELAY_HPP_
#define YSB_EXT_DELAY_YSBMQPEXTDELAY_HPP_

#include "../dataflow/Dataflow.hpp"
#include "../ysb_ext_delay/Config.hpp"

// multi-query, different predicates, same window size (APT Section 5.2.2; QUERY_PREDICATES): one branch per
// predicate, merged by summing the branch tags at the partial aggregation and the sink:
// connector -> predicate split -> map per branch -> partial agg -> sink -> collector (rank 0)
// serialized = true writes windows in order (Hewmeld)
class YSBMQPExtDelay : public Dataflow {
public:
	YSBMQPExtDelay(Config& cfg, bool serialized);
	~YSBMQPExtDelay() override;

private:
	std::vector<Vertex*> owned;
};

#endif
