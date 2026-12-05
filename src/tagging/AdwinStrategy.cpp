#include "AdwinStrategy.hpp"

#include "../../lib/adwin/Adwin.h"

AdwinStrategy::AdwinStrategy(int warmup, double lateThreshold, double sensitivityRate, int buckets, bool ingestionDelay)
		: adwin(new Adwin(buckets)), warmup(warmup), l(lateThreshold), dDelta(sensitivityRate), ingestion(ingestionDelay) {}

AdwinStrategy::~AdwinStrategy() { delete adwin; }

bool AdwinStrategy::driftDetected(double x, double sensitivity) {
	adwin->setDelta(sensitivity);
	return adwin->update(x);
}

void AdwinStrategy::onEvent(long ts, long t) {
	maxTs = std::max(maxTs, ts);
	// paper: tp - te; "lag" uses maxTs - te while the file is read at full speed (decision P1)
	long d = ingestion ? t - ts : maxTs - ts;
	if (seen < warmup) { // the paper's example uses exactly w warm-up tuples
		m = std::max(m, d);
		seen++;
		return;
	}
	totalElements++;
	chunkMax = std::max(chunkMax, d);
	if (driftDetected((double)d / std::max(m, 1L), delta)) {
		if (lateElements == 0)
			delta = std::min(1.0, delta / dDelta);
		if ((double)lateElements / totalElements < l) {
			advanceTo(maxTs - m);
			lateElements = 0;
			totalElements = 0;
			chunkMax = LONG_MIN;
		} else {
			m = chunkMax;
			delta = std::max(1e-23, delta * dDelta);
		}
	} else if (ts < W) {
		lateElements++;
	}
}
