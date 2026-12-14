// Unit checks for the tagging core and the watermark strategies.
// Build and run from AIRV2/:
//   mpic++ -std=c++14 -O1 -g -fsanitize=address,undefined -o tagging_test tests/tagging_test.cpp \
//     src/ysb_ext_delay/Config.cpp src/ysb_ext_delay/Tracker.cpp src/close_strategy/BoundedOOO.cpp \
//     src/close_strategy/AdwinStrategy.cpp src/communication/Message.cpp src/communication/Window.cpp \
//     lib/adwin/*.cpp && ./tagging_test
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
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

static void testSplit() {
	for (int m = 1; m <= 9; m++)
		for (int e = 0; e < 5; e++) {
			Sum s;
			for (int i = 0; i < m; i++) {
				uint64_t a;
				int eo;
				splitNumerator(3, e, m, i, a, eo);
				assert(a > 0);
				s.addNum(a, eo);
			}
			Sum whole;
			whole.addNum(3, e);
			assert(shl(s.M, 0) == shl(whole.M, s.E - whole.E));
		}
	puts("split: parts add up exactly for m = 1..9");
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
	assert(c.firstWindow() == 10 && c.lastWindow() == 15 && c.sizeOf(0) == 10000 && c.endOf(0, 15) == 160000);
	assert(c.windowOf(125000) == 12 && c.windowOf(129999) == 12 && c.windowOf(130000) == 13);
	assert(c.windowOf(100000) == 10 && c.windowOf(159999) == 15);
	assert(c.windowOf(99999) == -1 && c.windowOf(160000) == -1);
	puts("windows: tumbling 10 s, each event in one window, clipped to [first, last]");
}

static void testQueries() {
	Config c;
	c.startMs = 100000;
	c.lastEventMs = 159999;
	c.windowMs = 10000;
	c.queryWindowsMs = {10000, 20000};
	c.sliceMs = 10000;
	c.multiWindow = true;
	assert(c.queryCount() == 2 && c.firstOf(0) == 10 && c.lastOf(0) == 15 && c.firstOf(1) == 5 && c.lastOf(1) == 7);
	assert(c.windowOfSlice(0, 13) == 13 && c.windowOfSlice(1, 13) == 6 && c.windowOfSlice(1, 12) == 6);
	assert(c.packed(1, 6) == 13 && c.queryOf(13) == 1 && c.indexOf(13) == 6 && c.queryNo(13) == 2);
	std::vector<long> seq = c.windowSequence();
	std::vector<long> want = {c.packed(0, 10), c.packed(0, 11), c.packed(1, 5), c.packed(0, 12), c.packed(0, 13),
							  c.packed(1, 6),  c.packed(0, 14), c.packed(0, 15), c.packed(1, 7)};
	assert(seq == want);
	assert(c.isLastWindow(c.packed(0, 15)) && c.isLastWindow(c.packed(1, 7)) && !c.isLastWindow(c.packed(1, 6)));
	puts("queries: packed window ids, slice to window, release order by (end, query), last window per query");
}

int main(int argc, char** argv) {
	MPI_Init(&argc, &argv);
	testSplit();
	testTrackerExample1();
	testTrackerSenders();
	testBoundedOOO();
	testAdwinFigure1();
	testAdwinReal();
	testWindows();
	testQueries();
	puts("ALL TAGGING TESTS PASSED");
	MPI_Finalize();
	return 0;
}
