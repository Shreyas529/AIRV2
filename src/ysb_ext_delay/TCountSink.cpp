#include "TCountSink.hpp"

#include <climits>
#include <iostream>

void TCountSink::emit(int64_t w, const vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready) {
	Header h = makeHeader(rank, (uint64_t)cfg.clock(), 0, 1, w, rows.size());
	h.pt = pt;
	ob.put(chan(0, 0), h, rows.data(), sizeof(Agg), ready);
}

void TCountSink::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(Agg))) {
		if (tracker.isReleased(r.h.w)) { // Algorithm 1 line 3: must not occur (Def. 4, Claim 1)
			cerr << "ERROR: sink got a header for an already released window " << r.h.w << endl;
			tagAbort("header after release");
		}
		AggTable& t = results[r.h.w];
		addRows(t, r.rows, r.h.nrows);
		auto pt = lastPt.emplace(r.h.w, -1).first;
		pt->second = max(pt->second, r.h.pt);
		if (tracker.add(r.h)) {
			vector<Agg> rows = toRows(t);
			emit(r.h.w, rows, pt->second, ob, ready);
			results.erase(r.h.w);
			lastPt.erase(pt);
		}
	}
	pthread_mutex_unlock(&lock);
	ob.takeAll(ready);
	// delayIfConfigured();
	send(ready);
}
