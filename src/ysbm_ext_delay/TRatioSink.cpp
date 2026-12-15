#include "TRatioSink.hpp"

#include <map>

void TRatioSink::emit(int64_t w, const std::vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready) {
	std::map<int64_t, RatioRow> byCampaign; // kind 1 = clicks, kind 2 = views
	for (const Agg& a : rows) {
		RatioRow& r = byCampaign.emplace(a.key, RatioRow{a.key, 0, 0, 0, 0}).first->second;
		(a.kind == 1 ? r.clicks : r.views) = a.count;
		r.maxTs = std::max(r.maxTs, a.maxTs);
	}
	std::vector<RatioRow> out;
	for (auto& it : byCampaign) {
		RatioRow r = it.second;
		if (r.views == 0)
			r.views = 1;
		r.ratio = (double)r.clicks / r.views;
		out.push_back(r);
	}
	Header h = makeHeader(rank, (uint64_t)cfg.clock(), 0, 1, w, out.size());
	h.pt = pt;
	ob.put(chan(0, 0), h, out.data(), sizeof(RatioRow), ready);
}
