#ifndef TAGGING_CLOSESTRATEGY_HPP_
#define TAGGING_CLOSESTRATEGY_HPP_

#include <algorithm>
#include <climits>

class CloseStrategy {
public:
	virtual ~CloseStrategy() {}
	// after the event is tagged (Algorithm 2, line 7); t is the processing time in event-time units
	virtual void onEvent(long ts, long t) = 0;
	void advanceTo(long w) { W = std::max(W, w); }
	long watermark() const { return W; }
	bool canClose(long windowEnd) const { return W >= windowEnd; }

protected:
	long W = LONG_MIN;
};

CloseStrategy* makeCloseStrategy();

#endif
