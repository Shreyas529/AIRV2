#ifndef YSB_EXT_DELAY_YSBMQEXTDELAY_HPP_
#define YSB_EXT_DELAY_YSBMQEXTDELAY_HPP_

#include "../dataflow/Dataflow.hpp"
#include "../ysb_ext_delay/Config.hpp"

// multi-query, same predicate, different window sizes (APT Section 5.2.1; QUERY_WINDOWS_MS):
// connector -> filter -> map -> slice aggregation -> sink -> collector (rank 0)
// serialized = true writes windows in order (Hewmeld)
class YSBMQExtDelay : public Dataflow {
public:
	YSBMQExtDelay(Config& cfg, bool serialized);
	~YSBMQExtDelay() override;

private:
	std::vector<Vertex*> owned;
};

#endif
