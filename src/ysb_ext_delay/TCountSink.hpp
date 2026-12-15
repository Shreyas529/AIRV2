#ifndef YSB_EXT_DELAY_TCOUNTSINK_HPP_
#define YSB_EXT_DELAY_TCOUNTSINK_HPP_

#include <pthread.h>
#include <unordered_map>

#include "Rows.hpp"
#include "TVertex.hpp"
#include "Tracker.hpp"

// last-operator aggregation: the sink (Algorithm 1); sends each complete window to the collector
class TCountSink : public TVertex {
public:
	pthread_mutex_t lock; // one processing thread per upstream rank
	Tracker tracker;
	std::unordered_map<int64_t, AggTable> results;
	std::unordered_map<int64_t, int64_t> lastPt;
	TCountSink(int tag, int rank, int worldSize, Config& cfg, int expected)
			: TVertex(tag, rank, worldSize, cfg, "aggregate"), tracker(expected) {
		pthread_mutex_init(&lock, NULL);
		delayOnRelease = true;
	}
	void process(Message* m) override;

protected:
	// collector record: sender = sink rank, a = completion processing time, pt = last event's processing time
	virtual void emit(int64_t w, const std::vector<Agg>& rows, int64_t pt, Outbox& ob, Ready& ready);
};

#endif
