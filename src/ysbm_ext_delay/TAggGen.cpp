#include "TAggGen.hpp"

void TAggGen::emit(int64_t w, const std::vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready) {
	int64_t m = rows.size() > 0 ? rows.size() : 1;
	Header h = makeHeader(sid(), m, 0, m, w, rows.size());
	h.pt = pt;
	ob.put(chan(0, rank), h, rows.data(), sizeof(Agg), ready);
}
