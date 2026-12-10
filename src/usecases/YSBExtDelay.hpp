#ifndef YSB_EXT_DELAY_YSBEXTDELAY_HPP_
#define YSB_EXT_DELAY_YSBEXTDELAY_HPP_

#include "../dataflow/Dataflow.hpp"
#include "../ysb_ext_delay/Config.hpp"

// YSB with per-connector close strategies and completeness tags:
// connector -> filter -> map -> partial aggregation -> sink -> collector (rank 0)
class YSBExtDelay : public Dataflow {
public:
	explicit YSBExtDelay(Config& cfg);
	~YSBExtDelay() override;

private:
	std::vector<Vertex*> owned;
};

#endif
