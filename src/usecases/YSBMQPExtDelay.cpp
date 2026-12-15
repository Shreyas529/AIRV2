#include "YSBMQPExtDelay.hpp"

#include "../ysb_ext_delay/TCollector.hpp"
#include "../ysb_ext_delay/TConnector.hpp"
#include "../ysb_ext_delay/TCountSink.hpp"
#include "../ysb_ext_delay/TMap.hpp"
#include "../ysb_ext_delay/TPartialAgg.hpp"
#include "../ysb_ext_delay_serialized/TSerializedCollector.hpp"
#include "../ysbmq_ext_delay/TPredSplit.hpp"

YSBMQPExtDelay::YSBMQPExtDelay(Config& cfg, bool serialized) : Dataflow() {
	int W = worldSize, k = cfg.queryPredicates.size();
	if (k == 0)
		tagAbort("set QUERY_PREDICATES");
	Vertex* collector = serialized ? (Vertex*)new TSerializedCollector(20, rank, W, cfg) : new TCollector(20, rank, W, cfg);
	Vertex *src = new TConnector(1, rank, W, cfg), *split = new TPredSplit(2, rank, W, cfg);
	Vertex *partial = new TPartialAgg(3 + k, rank, W, cfg), *sink = new TCountSink(4 + k, rank, W, cfg, W);
	owned = {collector, src, split, partial, sink};
	addLink(src, split);
	for (int b = 0; b < k; b++) { // kind b + 1 tells the queries apart in the results
		Vertex* map = new TMap(3 + b, rank, W, cfg, b + 1);
		owned.push_back(map);
		addLink(split, map);
		addLink(map, partial);
	}
	addLink(partial, sink);
	addLink(sink, collector);
	for (Vertex* v : owned)
		v->initialize();
}

YSBMQPExtDelay::~YSBMQPExtDelay() {
	for (Vertex* v : owned)
		delete v;
}
