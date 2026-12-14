#ifndef YSB_EXT_DELAY_TRACKER_HPP_
#define YSB_EXT_DELAY_TRACKER_HPP_

#include <unordered_map>
#include <unordered_set>

#include "../communication/Message.hpp"

typedef unsigned __int128 u128;

u128 shl(u128 x, int k);
u128 add(u128 x, u128 y);

// part i of m of the numerator (a, e): the parts add up to (a, e) exactly (Section 5.1)
void splitNumerator(uint64_t a, int e, int m, int i, uint64_t& ao, int& eo);

// exact sum of dyadic numerators of one (sender, window), Algorithm 1 lines 6-8
struct Sum {
	u128 M = 0;
	int E = 0;
	void addNum(uint64_t a, int e);
};

struct SenderState {
	Sum sum;
	int64_t D = OPEN;
	bool done = false;
};

// Algorithm 1: completeness of each w over `expected` senders
class Tracker {
public:
	int expected;
	long discarded = 0;
	std::unordered_map<int64_t, std::unordered_map<int32_t, SenderState>> state;
	std::unordered_map<int64_t, int> done;
	std::unordered_set<int64_t> released;

	explicit Tracker(int expected) : expected(expected) {}
	bool isReleased(int64_t w) const { return released.count(w) > 0; }
	// true when this header completes w
	bool add(const Header& h);
};

#endif
