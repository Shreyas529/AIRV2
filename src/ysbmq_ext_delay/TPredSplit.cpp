#include "TPredSplit.hpp"

#include <climits>

#include "../ysb_ext_delay/Tracker.hpp"

void TPredSplit::process(Message* m) {
	int k = cfg.queryPredicates.size();
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		vector<bool> match(k, false);
		bool any = false;
		EventDG ev;
		if (r.h.nrows == 1) {
			ev = rowAt<EventDG>(r, 0);
			for (int b = 0; b < k; b++)
				any |= match[b] = strncmp(ev.event_type, cfg.queryPredicates[b].c_str(), 9) == 0;
		}
		if (!any) { // no branch gets the event: the whole header goes down branch 0
			Header h = r.h;
			h.nrows = 0;
			ob.put(chan(0, rank), h, nullptr, sizeof(EventDG), ready);
			continue;
		}
		for (int b = 0; b < k; b++) {
			Header h = r.h;
			int e;
			splitNumerator(r.h.a, r.h.e, k, b, h.a, e);
			h.e = e;
			h.nrows = match[b] ? 1 : 0;
			ob.put(chan(b, rank), h, match[b] ? &ev : nullptr, sizeof(EventDG), ready);
		}
	}
	ob.takeAll(ready);
	send(ready);
}
