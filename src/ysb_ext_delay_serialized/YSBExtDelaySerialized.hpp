#ifndef YSB_EXT_DELAY_SERIALIZED_HPP_
#define YSB_EXT_DELAY_SERIALIZED_HPP_

#include "../dataflow/Dataflow.hpp"
#include "../ysb_ext_delay/Config.hpp"

// YSBExtDelay with the always-ordered TSerializedCollector.
// YSB with per-connector close strategies and completeness tags:
// connector -> filter -> map -> partial aggregation -> sink -> collector (rank 0)
class YSBExtDelaySerialized : public Dataflow {
public:
	explicit YSBExtDelaySerialized(Config& cfg);
	~YSBExtDelaySerialized() override;

private:
	std::vector<Vertex*> owned;
};

#endif
