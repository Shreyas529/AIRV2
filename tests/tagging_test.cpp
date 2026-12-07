// Unit checks for the tagging core and the watermark strategies.
// Build and run from AIRV2/:
//   mpic++ -std=c++14 -O1 -g -fsanitize=address,undefined -o tagging_test tests/tagging_test.cpp \
//     src/ysb_ext_delay/Config.cpp src/ysb_ext_delay/Tracker.cpp src/close_strategy/BoundedOOO.cpp \
//     src/close_strategy/AdwinStrategy.cpp src/communication/Message.cpp src/communication/Window.cpp \
//     lib/adwin/*.cpp && ./tagging_test
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <mpi.h>
#include <random>
#include <set>

#include "../src/ysb_ext_delay/Config.hpp"
#include "../src/ysb_ext_delay/Tracker.hpp"
#include "../src/close_strategy/AdwinStrategy.hpp"
#include "../src/close_strategy/BoundedOOO.hpp"

static Header hdr(int sender, uint64_t a, int e, int64_t den, int64_t w) {
	Header h;
	memset(&h, 0, sizeof(h));
	h.sender = sender;
	h.a = a;
	h.e = e;
	h.den = den;
	h.w = w;
	return h;
}

static void testTrackerExample1() {
	Tracker t(1);
	for (int i = 0; i < 10; i++)
		assert(!t.add(hdr(7, 1, 0, OPEN, 3)));
	assert(!t.add(hdr(7, 0, 0, 12, 3)));
	assert(!t.add(hdr(7, 1, 0, OPEN, 3)));
	assert(t.add(hdr(7, 1, 0, OPEN, 3)));
	assert(t.isReleased(3));
	assert(!t.add(hdr(7, 1, 0, OPEN, 3)) && t.discarded == 1);
	puts("tracker: paper Example 1 (12 events, residue after 10) releases on the 12th");
}

static void testTrackerSenders() {
	Tracker t(2);
	assert(!t.add(hdr(1, 1, 0, 1, 5)));
	assert(!t.add(hdr(2, 1, 0, OPEN, 5)));
	assert(!t.add(hdr(2, 0, 0, 2, 5)));
	assert(t.add(hdr(2, 1, 0, OPEN, 5)));
	Tracker merged(1);
	assert(!merged.add(hdr(1, 2, 0, 1, 9)));
	puts("tracker: needs all senders; residue 0/2 then the 2nd event completes; merged 1/1 copies never complete");
}

static void testBoundedOOO() {
	BoundedOOO b(5000);
	b.onEvent(10000, 0);
	assert(b.watermark() == 5000);
	b.onEvent(9000, 0);
	assert(b.watermark() == 5000);
	b.onEvent(20000, 0);
	assert(b.watermark() == 15000 && b.canClose(15000) && !b.canClose(15001));
	b.advanceTo(12000);
	assert(b.watermark() == 15000);
	b.advanceTo(30000);
	assert(b.watermark() == 30000);
	puts("bounded out-of-orderness: W = maxTs - B, never decreases; idle rule only raises W");
}

// replays Figure 1 of the EDBT 2019 paper: drifts are scripted at tp = 103, 106, 108, 110
class ScriptedAdwin : public AdwinStrategy {
public:
	std::set<long> driftAt;
	long now = 0;
	ScriptedAdwin() : AdwinStrategy(3, 0.5, 1.0, 5, true) {}

protected:
	bool driftDetected(double, double) override { return driftAt.count(now) > 0; }
};

static void testAdwinFigure1() {
	ScriptedAdwin a;
	a.driftAt = {103, 106, 108, 110};
	long tp[] = {100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110};
	long te[] = {95, 97, 96, 100, 102, 94, 103, 96, 106, 99, 109};
	long expectW[] = {LONG_MIN, LONG_MIN, LONG_MIN, 94, 94, 94, 97, 97, 97, 97, 98};
	for (int i = 0; i < 11; i++) {
		a.now = tp[i];
		a.onEvent(te[i], tp[i]);
		assert(a.watermark() == expectW[i]);
		if (i == 2)
			assert(a.getSkew() == 6);
		if (i == 8)
			assert(a.getSkew() == 11);
	}
	puts("adwin: paper Figure 1 replayed (m = 6, wm 94, 97, held with m = 11, then 98)");
}

static void testAdwinReal() {
	AdwinStrategy a(1000, 1.0, 1.0, 5, false);
	std::mt19937 g(7);
	std::uniform_int_distribution<int> lag(0, 3000);
	long last = LONG_MIN;
	for (long i = 0; i < 60000; i++) {
		long ts = i - (i > 30000 ? lag(g) * 2 : lag(g));
		a.onEvent(ts, 0);
		if (i < 1000)
			assert(a.watermark() == LONG_MIN);
		assert(a.watermark() >= last);
		last = a.watermark();
	}
	assert(last > 0);
	printf("adwin: real detector, W stays put in warm-up, never decreases, ends at %ld (skew %ld)\n", last, a.getSkew());
}

static void testWindows() {
	Config c;
	c.startMs = 100000;
	c.lastEventMs = 159999;
	c.windowMs = 10000;
	assert(c.firstWindow() == 10 && c.lastWindow() == 15 && c.windowCount() == 6 && c.windowEnd(15) == 160000);
	assert(c.windowOf(125000) == 12 && c.windowOf(129999) == 12 && c.windowOf(130000) == 13);
	assert(c.windowOf(100000) == 10 && c.windowOf(159999) == 15);
	assert(c.windowOf(99999) == -1 && c.windowOf(160000) == -1);
	puts("windows: tumbling 10 s, each event in one window, clipped to [first, last]");
}

int main(int argc, char** argv) {
	MPI_Init(&argc, &argv);
	testTrackerExample1();
	testTrackerSenders();
	testBoundedOOO();
	testAdwinFigure1();
	testAdwinReal();
	testWindows();
	puts("ALL TAGGING TESTS PASSED");
	MPI_Finalize();
	return 0;
}
