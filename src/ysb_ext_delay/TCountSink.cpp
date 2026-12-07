#include "TCountSink.hpp"

#include <climits>
#include <iostream>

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
			// collector record: sender = sink rank, a = completion processing time, pt = last event's processing time
			Header h = makeHeader(rank, (uint64_t)cfg.clock(), 0, 1, r.h.w, rows.size());
			h.pt = pt->second;
			ob.put(chan(0, 0), h, rows.data(), sizeof(Agg), ready);
			results.erase(r.h.w);
			lastPt.erase(pt);
		}
	}
	pthread_mutex_unlock(&lock);
	ob.takeAll(ready);
	send(ready);
}
