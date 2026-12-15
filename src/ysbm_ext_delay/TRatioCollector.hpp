#ifndef YSBM_EXT_DELAY_TRATIOCOLLECTOR_HPP_
#define YSBM_EXT_DELAY_TRATIOCOLLECTOR_HPP_

#include "RatioRow.hpp"
#include "../ysb_ext_delay/TCollector.hpp"

class TRatioCollector : public TCollector {
public:
	TRatioCollector(int tag, int rank, int worldSize, Config& cfg)
			: TCollector(tag, rank, worldSize, cfg, "\tkey\tclicks\tviews\tratio\tmax_event_time\n") {}

protected:
	size_t rowSize() const override { return sizeof(RatioRow); }
	std::string line(const RecordView& r, int i) const override { return tsvLine(rowAt<RatioRow>(r, i)); }
};

#endif
