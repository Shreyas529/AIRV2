#ifndef YSB_EXT_DELAY_YSBMEXTDELAY_HPP_
#define YSB_EXT_DELAY_YSBMEXTDELAY_HPP_

#include "../dataflow/Dataflow.hpp"
#include "../ysb_ext_delay/Config.hpp"

// YSB* with per-connector close strategies and completeness tags: click and view counts per campaign, each
// aggregated by its own generator, then merged by a second windowed operator:
// connector -> split -> map -> partial agg -> aggregation generator -> sink -> collector (rank 0)
// serialized = true writes windows in order (Hewmeld)
class YSBMExtDelay : public Dataflow {
public:
	YSBMExtDelay(Config& cfg, bool serialized);
	~YSBMExtDelay() override;

private:
	std::vector<Vertex*> owned;
};

#endif
