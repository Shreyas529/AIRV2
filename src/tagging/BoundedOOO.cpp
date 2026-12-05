#include "BoundedOOO.hpp"

#include "AdwinStrategy.hpp"
#include "Tagging.hpp"

void BoundedOOO::onEvent(long ts, long) {
	maxTs = std::max(maxTs, ts);
	advanceTo(maxTs - bound);
}

CloseStrategy* makeCloseStrategy() {
	Config& c = Config::get();
	if (c.watermark == "adwin")
		return new AdwinStrategy(c.adwinWarmup, c.adwinL, c.adwinDDelta, c.adwinBuckets, c.adwinInput == "ingestion");
	return new BoundedOOO(c.bMs);
}
