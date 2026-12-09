#ifndef CLOSE_STRATEGY_BOUNDEDOOO_HPP_
#define CLOSE_STRATEGY_BOUNDEDOOO_HPP_

#include "CloseStrategy.hpp"

class BoundedOOO : public CloseStrategy {
public:
	explicit BoundedOOO(long bound) : bound(bound) {}
	void onEvent(long ts, long t) override;
	long getBound() const { return bound; }
	void setBound(long b) { bound = b; }

private:
	long bound;
	long maxTs = LONG_MIN;
};

#endif
