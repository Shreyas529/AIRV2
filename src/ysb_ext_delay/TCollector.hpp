#ifndef YSB_EXT_DELAY_TCOLLECTOR_HPP_
#define YSB_EXT_DELAY_TCOLLECTOR_HPP_

#include <fstream>
#include <map>
#include <pthread.h>
#include <unordered_set>

#include "Rows.hpp"
#include "TVertex.hpp"

// rank 0 writes results; RELEASE=apt writes each window on arrival, ordered (Hewmeld) in window order;
// ends the run when every window has been written
class TCollector : public TVertex {
public:
	struct Done {
		int sender;
		long completeMs, pt;
		std::vector<std::string> rows; // results.tsv columns after the window
	};
	pthread_mutex_t lock; // one processing thread per sink rank
	bool ratio; // rows are RatioRow (YSB*) instead of Agg
	std::vector<long> sequence; // every window id in release order (Hewmeld)
	size_t nextIdx = 0;
	long expectedWindows, order = 0, latencySum = 0, latencyN = 0;
	std::unordered_set<int64_t> seen;
	std::map<int64_t, Done> pending;
	std::ofstream results, releases;
	TCollector(int tag, int rank, int worldSize, Config& cfg, bool ratio = false);
	void process(Message* m) override;

private:
	void write(int64_t w, const Done& d);
};

#endif
