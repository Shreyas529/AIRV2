#include "Tracker.hpp"

u128 shl(u128 x, int k) {
	if (k < 0 || k >= 128 || (k > 0 && (x >> (128 - k)) != 0))
		tagAbort("numerator exceeds 128 bits");
	return x << k;
}

u128 add(u128 x, u128 y) {
	if (x + y < x)
		tagAbort("numerator exceeds 128 bits");
	return x + y;
}

void splitNumerator(uint64_t a, int e, int m, int i, uint64_t& ao, int& eo) {
	int p = 0;
	while ((1L << p) < m)
		p++;
	eo = e + p;
	ao = a;
	if (i == 0 && __builtin_mul_overflow(a, (uint64_t)((1L << p) - m + 1), &ao))
		tagAbort("numerator exceeds 64 bits");
	if (eo >= 128)
		tagAbort("numerator exceeds 128 bits");
}

void Sum::addNum(uint64_t a, int e) {
	if (e > E) {
		M = shl(M, e - E);
		E = e;
	}
	M = add(M, shl(a, E - e));
}

bool Tracker::add(const Header& h) {
	if (released.count(h.w)) {
		discarded++; // must not occur (Def. 4, Claim 1)
		return false;
	}
	SenderState& s = state[h.w][h.sender];
	s.sum.addNum(h.a, h.e);
	if (h.den != OPEN)
		s.D = h.den;
	if (!s.done && s.D != OPEN && s.sum.M == shl((u128)s.D, s.sum.E)) {
		s.done = true;
		if (++done[h.w] == expected) {
			released.insert(h.w);
			state.erase(h.w);
			done.erase(h.w);
			return true;
		}
	}
	return false;
}
