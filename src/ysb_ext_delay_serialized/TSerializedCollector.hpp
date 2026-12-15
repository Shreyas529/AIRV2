#ifndef YSB_EXT_DELAY_SERIALIZED_TCOLLECTOR_HPP_
#define YSB_EXT_DELAY_SERIALIZED_TCOLLECTOR_HPP_

#include <fstream>
#include <map>
#include <pthread.h>
#include <unordered_set>

#include "../ysb_ext_delay/Rows.hpp"
#include "../ysb_ext_delay/TVertex.hpp"

// serialized variant of TCollector: always releases in window order (like SerializedCollector)
class TSerializedCollector : public TVertex {
public:
	struct Done {
		int sender;
		long completeMs, pt;
		std::vector<std::string> rows; // results.tsv columns after the window
	};
	pthread_mutex_t lock; // one processing thread per sink rank
	std::vector<long> sequence; // every window id in release order (Hewmeld)
	size_t nextIdx = 0;
	long expectedWindows, order = 0, latencySum = 0, latencyN = 0;
	std::unordered_set<int64_t> seen;
	std::map<int64_t, Done> pending;
	std::ofstream results, releases;
	TSerializedCollector(int tag, int rank, int worldSize, Config& cfg, const char* cols = "\tkey\tkind\tcount\tmax_event_time\n");
	void process(Message* m) override;

protected:
	virtual size_t rowSize() const { return sizeof(Agg); }
	virtual std::string line(const RecordView& r, int i) const { return tsvLine(rowAt<Agg>(r, i)); }

private:
	void write(int64_t w, const Done& d);
};

#endif
