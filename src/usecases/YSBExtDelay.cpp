#include "YSBExtDelay.hpp"

#include "../ysb_ext_delay/TCollector.hpp"
#include "../ysb_ext_delay/TConnector.hpp"
#include "../ysb_ext_delay/TCountSink.hpp"
#include "../ysb_ext_delay/TFilter.hpp"
#include "../ysb_ext_delay/TMap.hpp"
#include "../ysb_ext_delay/TPartialAgg.hpp"

YSBExtDelay::YSBExtDelay(Config& cfg) : Dataflow() {
	int W = worldSize;
	Vertex* collector = new TCollector(20, rank, W, cfg); // same construction order as before the split
	Vertex *src = new TConnector(1, rank, W, cfg), *filter = new TFilter(2, rank, W, cfg),
		   *map = new TMap(3, rank, W, cfg, 0), *partial = new TPartialAgg(4, rank, W, cfg),
		   *sink = new TCountSink(5, rank, W, cfg, W);
	owned = {collector, src, filter, map, partial, sink};
	addLink(src, filter);
	addLink(filter, map);
	addLink(map, partial);
	addLink(partial, sink);
	addLink(sink, collector);
	for (Vertex* v : owned)
		v->initialize();
}

YSBExtDelay::~YSBExtDelay() {
	for (Vertex* v : owned)
		delete v;
}
