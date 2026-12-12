#include "TSplit.hpp"

#include <climits>

static bool isType(const EventDG& ev, const char* t) { return strncmp(ev.event_type, t, 9) == 0; }

void TSplit::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		int branch = -1;
		EventDG ev;
		if (r.h.nrows == 1) {
			ev = rowAt<EventDG>(r, 0);
			branch = isType(ev, "click") ? 0 : isType(ev, "view") ? 1 : -1;
		}
		for (int b = 0; b < 2; b++) {
			Header h = r.h;
			h.nrows = b == branch ? 1 : 0;
			ob.put(chan(b, rank), h, b == branch ? &ev : nullptr, sizeof(EventDG), ready);
		}
	}
	ob.takeAll(ready);
	send(ready);
}
