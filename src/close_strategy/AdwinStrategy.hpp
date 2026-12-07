#ifndef CLOSE_STRATEGY_ADWINSTRATEGY_HPP_
#define CLOSE_STRATEGY_ADWINSTRATEGY_HPP_

#include "CloseStrategy.hpp"

class Adwin;

// Algorithm 1 of Awad, Traub, Sakr: Adaptive Watermarks (EDBT 2019)
class AdwinStrategy : public CloseStrategy {
public:
	AdwinStrategy(int warmup, double lateThreshold, double sensitivityRate, int buckets, bool ingestionDelay);
	~AdwinStrategy() override;
	void onEvent(long ts, long t) override;

	long getSkew() const { return m; }
	double getSensitivity() const { return delta; }
	int getWarmup() const { return warmup; }
	double getLateThreshold() const { return l; }
	double getSensitivityRate() const { return dDelta; }
	void setLateThreshold(double v) { l = v; }
	void setSensitivityRate(double v) { dDelta = v; }

protected:
	virtual bool driftDetected(double x, double sensitivity);

private:
	Adwin* adwin;
	int warmup, seen = 0;
	double l, dDelta, delta = 1;
	bool ingestion;
	long m = 0, maxTs = LONG_MIN, chunkMax = LONG_MIN, lateElements = 0, totalElements = 0;
};

#endif
