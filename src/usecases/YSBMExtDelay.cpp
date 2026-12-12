#include "YSBMExtDelay.hpp"

#include "../ysb_ext_delay/TAggGen.hpp"
#include "../ysb_ext_delay/TCollector.hpp"
#include "../ysb_ext_delay/TConnector.hpp"
#include "../ysb_ext_delay/TMap.hpp"
#include "../ysb_ext_delay/TPartialAgg.hpp"
#include "../ysb_ext_delay/TRatioSink.hpp"
#include "../ysb_ext_delay/TSplit.hpp"
#include "../ysb_ext_delay_serialized/TSerializedCollector.hpp"

YSBMExtDelay::YSBMExtDelay(Config& cfg, bool serialized) : Dataflow() {
	int W = worldSize;
	Vertex* collector = serialized ? (Vertex*)new TSerializedCollector(20, rank, W, cfg, true) : new TCollector(20, rank, W, cfg, true);
	Vertex *src = new TConnector(1, rank, W, cfg), *split = new TSplit(2, rank, W, cfg),
		   *mapC = new TMap(3, rank, W, cfg, 1), *mapV = new TMap(4, rank, W, cfg, 2),
		   *partC = new TPartialAgg(5, rank, W, cfg), *partV = new TPartialAgg(6, rank, W, cfg),
		   *aggC = new TAggGen(7, rank, W, cfg, W), *aggV = new TAggGen(8, rank, W, cfg, W),
		   *ratio = new TRatioSink(9, rank, W, cfg, 2);
	owned = {collector, src, split, mapC, mapV, partC, partV, aggC, aggV, ratio};
	addLink(src, split);
	addLink(split, mapC);
	addLink(split, mapV);
	addLink(mapC, partC);
	addLink(mapV, partV);
	addLink(partC, aggC);
	addLink(partV, aggV);
	addLink(aggC, ratio);
	addLink(aggV, ratio);
	addLink(ratio, collector);
	for (Vertex* v : owned)
		v->initialize();
}

YSBMExtDelay::~YSBMExtDelay() {
	for (Vertex* v : owned)
		delete v;
}
