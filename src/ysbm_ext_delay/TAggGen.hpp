#ifndef YSBM_EXT_DELAY_TAGGGEN_HPP_
#define YSBM_EXT_DELAY_TAGGGEN_HPP_

#include "../ysb_ext_delay/TCountSink.hpp"

// aggregation generator (Section 5.4): like the sink, but sends each complete window's table to the next
// operator of the same rank as one record of m rows, tagged m/m (1/1 when empty)
class TAggGen : public TCountSink {
public:
	TAggGen(int tag, int rank, int worldSize, Config& cfg, int expected) : TCountSink(tag, rank, worldSize, cfg, expected) {}

protected:
	void emit(int64_t w, const std::vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready) override;
};

#endif
