#ifndef YSBMQ_EXT_DELAY_TSLICEAGG_HPP_
#define YSBMQ_EXT_DELAY_TSLICEAGG_HPP_

#include "../ysb_ext_delay/TPartialAgg.hpp"

// partial aggregation for several query windows (Section 5.2.1): an event's payload is summed once per slice,
// its tag goes to every query window it is tagged for, and each window is built from the slices it covers
class TSliceAgg : public TPartialAgg {
public:
	TSliceAgg(int tag, int rank, int worldSize, Config& cfg) : TPartialAgg(tag, rank, worldSize, cfg) {}
	void process(Message* m) override;
};

#endif
