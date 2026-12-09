#include "TMap.hpp"

#include <climits>
#include <fstream>

AdMap::AdMap(const std::string& mappingFile) {
	std::ifstream in(mappingFile);
	if (!in)
		tagAbort("cannot open MAPPING_FILE");
	for (std::string line; getline(in, line);)
		if (line.size() >= 76)
			adToCampaign[line.substr(1, 36)] = stol(line.substr(40, 36), nullptr, 16);
}

long AdMap::campaign(const char* adId) const {
	auto it = adToCampaign.find(std::string(adId, strnlen(adId, 36)));
	return it == adToCampaign.end() ? -1 : it->second;
}

void TMap::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		Header h = r.h;
		KV kv;
		if (h.nrows == 1) {
			EventDG ev = rowAt<EventDG>(r, 0);
			kv.key = ads.campaign(ev.ad_id);
			kv.kind = kind;
			kv.ts = ev.event_time;
		}
		ob.put(chan(0, rank), h, &kv, sizeof(KV), ready);
	}
	ob.takeAll(ready);
	send(ready);
}
