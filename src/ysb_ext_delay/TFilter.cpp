#include "TFilter.hpp"

#include <climits>

static bool isType(const EventDG& ev, const char* t) { return strncmp(ev.event_type, t, 9) == 0; }

void TFilter::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		Header h = r.h;
		EventDG ev;
		bool keep = h.nrows == 1 && (ev = rowAt<EventDG>(r, 0), isType(ev, "click"));
		h.nrows = keep ? 1 : 0;
		ob.put(chan(0, rank), h, keep ? &ev : nullptr, sizeof(EventDG), ready);
	}
	ob.takeAll(ready);
	send(ready);
}
