#include "TSliceAgg.hpp"

#include <tuple>

void TSliceAgg::process(Message* m) {
	Groups groups;
	std::map<std::tuple<int32_t, int64_t, int32_t>, AggTable> slices; // (sender, slice, queries open): payload
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(KV))) {
		if (r.h.mask == 0) { // residue: the header of one query window
			Group& g = groups[make_pair(r.h.sender, r.h.w)];
			g.sum.addNum(r.h.a, r.h.e);
			if (r.h.den != OPEN)
				g.den = r.h.den;
			g.pt = max(g.pt, r.h.pt);
			continue;
		}
		if (r.h.den != OPEN)
			tagAbort("event record with a denominator");
		for (int q = 0; q < cfg.queryCount(); q++)
			if (r.h.mask >> q & 1) {
				Group& g = groups[make_pair(r.h.sender, cfg.packed(q, cfg.windowOfSlice(q, r.h.w)))];
				g.sum.addNum(r.h.a, r.h.e);
				g.pt = max(g.pt, r.h.pt);
			}
		AggTable& t = slices[make_tuple(r.h.sender, r.h.w, r.h.mask)];
		for (int i = 0; i < r.h.nrows; i++) {
			KV kv = rowAt<KV>(r, i);
			auto& v = t[make_pair(kv.key, kv.kind)];
			v.first++;
			v.second = max(v.second, kv.ts);
		}
	}
	for (auto& it : slices)
		for (int q = 0; q < cfg.queryCount(); q++)
			if (std::get<2>(it.first) >> q & 1) {
				Group& g = groups[make_pair(std::get<0>(it.first), cfg.packed(q, cfg.windowOfSlice(q, std::get<1>(it.first))))];
				for (auto& row : it.second) {
					auto& v = g.rows[row.first];
					v.first += row.second.first;
					v.second = max(v.second, row.second.second);
				}
			}
	emit(groups);
}
