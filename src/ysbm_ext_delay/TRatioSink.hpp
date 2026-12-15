#ifndef YSBM_EXT_DELAY_TRATIOSINK_HPP_
#define YSBM_EXT_DELAY_TRATIOSINK_HPP_

#include "../ysb_ext_delay/TCountSink.hpp"
#include "RatioRow.hpp"

// YSB* last operator: waits for the click and the view generator (Algorithm 1), then sends the collector one
// RatioRow per campaign: clicks / views, a campaign without views counting 1 view, as in YSB*'s WinJoinYSBM
class TRatioSink : public TCountSink {
public:
	TRatioSink(int tag, int rank, int worldSize, Config& cfg, int expected) : TCountSink(tag, rank, worldSize, cfg, expected) {}

protected:
	void emit(int64_t w, const std::vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready) override;
};

#endif
