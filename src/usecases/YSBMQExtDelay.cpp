#include "YSBMQExtDelay.hpp"

#include "../ysb_ext_delay/TCollector.hpp"
#include "../ysb_ext_delay/TConnector.hpp"
#include "../ysb_ext_delay/TCountSink.hpp"
#include "../ysb_ext_delay/TFilter.hpp"
#include "../ysb_ext_delay/TMap.hpp"
#include "../ysb_ext_delay_serialized/TSerializedCollector.hpp"
#include "../ysbmq_ext_delay/TSliceAgg.hpp"

YSBMQExtDelay::YSBMQExtDelay(Config& cfg, bool serialized) : Dataflow() {
	if (cfg.queryWindowsMs.empty())
		tagAbort("set QUERY_WINDOWS_MS");
	cfg.multiWindow = true;
	int W = worldSize;
	Vertex* collector = serialized ? (Vertex*)new TSerializedCollector(20, rank, W, cfg) : new TCollector(20, rank, W, cfg);
	Vertex *src = new TConnector(1, rank, W, cfg), *filter = new TFilter(2, rank, W, cfg),
		   *map = new TMap(3, rank, W, cfg, 0), *slices = new TSliceAgg(4, rank, W, cfg),
		   *sink = new TCountSink(5, rank, W, cfg, W);
	owned = {collector, src, filter, map, slices, sink};
	addLink(src, filter);
	addLink(filter, map);
	addLink(map, slices);
	addLink(slices, sink);
	addLink(sink, collector);
	for (Vertex* v : owned)
		v->initialize();
}

YSBMQExtDelay::~YSBMQExtDelay() {
	for (Vertex* v : owned)
		delete v;
}
