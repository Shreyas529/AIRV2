#include "TPartialAgg.hpp"

#include <climits>
#include <map>

#include "Rows.hpp"
#include "Tracker.hpp"

void TPartialAgg::process(Message* m) {
	Groups groups;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(KV))) {
		Group& gr = groups[make_pair(r.h.sender, r.h.w)];
		gr.sum.addNum(r.h.a, r.h.e);
		if (r.h.den != OPEN)
			gr.den = r.h.den;
		gr.pt = max(gr.pt, r.h.pt);
		for (int i = 0; i < r.h.nrows; i++) {
			KV kv = rowAt<KV>(r, i);
			auto& v = gr.rows[make_pair(kv.key, kv.kind)];
			v.first++;
			v.second = max(v.second, kv.ts);
		}
	}
	emit(groups);
}

void TPartialAgg::emit(Groups& groups) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (auto& it : groups) {
		Sum& s = it.second.sum;
		while (s.E > 0 && (s.M & 1) == 0) {
			s.M >>= 1;
			s.E--;
		}
		if (s.M >> 64)
			tagAbort("merged numerator exceeds 64 bits");
		int64_t w = it.first.second;
		vector<Agg> rows = toRows(it.second.rows);
		Header h = makeHeader(it.first.first, (uint64_t)s.M, s.E, it.second.den, w, rows.size());
		h.pt = it.second.pt;
		ob.put(chan(0, (int)(w % worldSize)), h, rows.data(), sizeof(Agg), ready);
	}
	ob.takeAll(ready);
	send(ready);
}
