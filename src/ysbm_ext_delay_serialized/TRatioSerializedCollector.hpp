#ifndef YSBM_EXT_DELAY_SERIALIZED_TRATIOSERIALIZEDCOLLECTOR_HPP_
#define YSBM_EXT_DELAY_SERIALIZED_TRATIOSERIALIZEDCOLLECTOR_HPP_

#include "../ysbm_ext_delay/RatioRow.hpp"
#include "../ysb_ext_delay_serialized/TSerializedCollector.hpp"

class TRatioSerializedCollector : public TSerializedCollector {
public:
	TRatioSerializedCollector(int tag, int rank, int worldSize, Config& cfg)
			: TSerializedCollector(tag, rank, worldSize, cfg, "\tkey\tclicks\tviews\tratio\tmax_event_time\n") {}

protected:
	size_t rowSize() const override { return sizeof(RatioRow); }
	std::string line(const RecordView& r, int i) const override { return tsvLine(rowAt<RatioRow>(r, i)); }
};

#endif
