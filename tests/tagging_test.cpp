// Unit checks for the tagging core and the watermark strategies.
// Build and run from AIRV2/:
//   mpic++ -std=c++14 -O1 -g -fsanitize=address,undefined -o tagging_test tests/tagging_test.cpp \
//     src/tagging/Tagging.cpp src/tagging/BoundedOOO.cpp src/tagging/AdwinStrategy.cpp \
//     src/communication/Message.cpp src/communication/Window.cpp lib/adwin/*.cpp && ./tagging_test
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <mpi.h>
#include <random>
#include <set>

#include "../src/tagging/AdwinStrategy.hpp"
#include "../src/tagging/BoundedOOO.hpp"
#include "../src/tagging/Tagging.hpp"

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
	assert(!t.add(hdr(2, 2, 2, OPEN, 5)));
	assert(!t.add(hdr(2, 1, 2, OPEN, 5)));
	assert(!t.add(hdr(2, 0, 0, 1, 5)));
	assert(t.add(hdr(2, 1, 2, OPEN, 5)));
	Tracker merged(1);
	assert(!merged.add(hdr(1, 2, 0, 1, 9)));
	puts("tracker: needs all senders; flat-map parts 2/4+1/4+1/4 complete; merged 1/1 copies never complete");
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
	setenv("DATA_FILE", "x", 1);
	setenv("START_MS", "100000", 1);
	setenv("LAST_EVENT_MS", "159999", 1);
	setenv("WINDOW_MS", "10000", 1);
	setenv("SLIDE_MS", "2000", 1);
	Config& c = Config::get();
	assert(c.firstWindow() == 50 && c.lastWindow() == 79 && c.windowEnd(79) == 168000);
	std::vector<long> w = c.windowsOf(120000);
	assert(w.size() == 5 && w.front() == 56 && w.back() == 60);
	assert(c.windowsOf(121999) == w && c.windowsOf(122000).front() == 57);
	assert(c.windowsOf(100500).size() == 1 && c.windowsOf(100500).front() == 50);
	assert(c.windowsOf(159999).size() == 5 && c.windowsOf(99999).empty());
	assert(c.sliceMs() == 2000 && c.windowStart(56) == 112000 && c.windowHasSlice(56, 56) && c.windowHasSlice(56, 60));
	assert(!c.windowHasSlice(56, 55) && !c.windowHasSlice(56, 61));
	c.slideMs = 3000;
	assert(c.sliceMs() == 1000 && c.windowHasSlice(40, 120) && c.windowHasSlice(40, 129) && !c.windowHasSlice(40, 130));
	c.slideMs = 0;
	assert(c.sliceMs() == 10000 && c.windowHasSlice(12, 12) && !c.windowHasSlice(12, 13));
	assert(c.windowsOf(125000) == std::vector<long>{12} && c.windowEnd(12) == 130000 && c.windowsOf(99999).empty());
	c.slideMs = 2000;
	puts("windows: 10 s / 2 s, each event in up to 5 windows, clipped to [first, last]; tumbling in 1; slice membership");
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
	puts("ALL TAGGING TESTS PASSED");
	MPI_Finalize();
	return 0;
}
