#include "BoundedOOO.hpp"

void BoundedOOO::onEvent(long ts, long) {
	maxTs = std::max(maxTs, ts);
	advanceTo(maxTs - bound);
}
