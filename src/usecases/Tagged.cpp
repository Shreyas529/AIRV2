#include "Tagged.hpp"

#include "../tagging/TOperators.hpp"

bool Tagged::known(const std::string& n) {
	return n == "TYSB" || n == "TSliding" || n == "TFlatMap" || n == "TSplit" || n == "TJoin" || n == "TYSBM" || n == "TMultiQuery";
}

Vertex* Tagged::keep(Vertex* v) {
	owned.push_back(v);
	return v;
}

Tagged::Tagged(const std::string& n) : Dataflow() {
	Config& c = Config::get();
	int W = worldSize;
	if ((n == "TSliding") != c.sliding())
		tagAbort("set SLIDE_MS > 0 for TSliding only");
	if (n == "TMultiQuery") { // APT use case (iii): same predicate, one tumbling window size per query
		c.queries.clear();
		for (long size : c.queryWindowsMs)
			c.queries.push_back({size, 0});
	}

	Vertex* collector = keep(new TCollector(20, rank, W));
	if (n == "TYSB" || n == "TSliding" || n == "TMultiQuery") { // the connector tags each (event, window) of each query
		Vertex *src = keep(new TConnector(1, rank, W, false)), *filter = keep(new TFilter(2, rank, W)),
			   *map = keep(new TMap(3, rank, W, 0)), *partial = keep(new TPartialAgg(4, rank, W)),
			   *sink = keep(new TCountSink(5, rank, W, W));
		addLink(src, filter);
		addLink(filter, map);
		addLink(map, partial);
		addLink(partial, sink);
		addLink(sink, collector);
	} else if (n == "TFlatMap") {
		Vertex *src = keep(new TConnector(1, rank, W, false)), *flat = keep(new TFlatMap(2, rank, W)),
			   *partial = keep(new TPartialAgg(3, rank, W)), *sink = keep(new TCountSink(4, rank, W, W));
		addLink(src, flat);
		addLink(flat, partial);
		addLink(partial, sink);
		addLink(sink, collector);
	} else if (n == "TSplit") {
		Vertex *src = keep(new TConnector(1, rank, W, false)), *split = keep(new TSplit(2, rank, W, true)),
			   *clicks = keep(new TMap(3, rank, W, 1)), *views = keep(new TMap(4, rank, W, 2)),
			   *partial = keep(new TPartialAgg(5, rank, W)), *sink = keep(new TCountSink(6, rank, W, W));
		addLink(src, split);
		addLink(split, clicks);
		addLink(split, views);
		addLink(clicks, partial);
		addLink(views, partial);
		addLink(partial, sink);
		addLink(sink, collector);
	} else if (n == "TJoin") {
		Vertex *src = keep(new TConnector(1, rank, W, true)), *join = keep(new TStreamJoin(2, rank, W, W)),
			   *partial = keep(new TPartialAgg(3, rank, W)), *sink = keep(new TCountSink(4, rank, W, 1));
		addLink(src, join);
		addLink(join, partial);
		addLink(partial, sink);
		addLink(sink, collector);
	} else if (n == "TYSBM") {
		Vertex *src = keep(new TConnector(1, rank, W, false)), *split = keep(new TSplit(2, rank, W, false)),
			   *mapC = keep(new TMap(3, rank, W, 1)), *mapV = keep(new TMap(4, rank, W, 2)),
			   *partC = keep(new TPartialAgg(5, rank, W)), *partV = keep(new TPartialAgg(6, rank, W)),
			   *aggC = keep(new TAggGen(7, rank, W, W)), *aggV = keep(new TAggGen(8, rank, W, W)),
			   *ratio = keep(new TCountSink(9, rank, W, 2));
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
	} else {
		tagAbort("unknown tagged use case");
	}
	for (Vertex* v : owned)
		v->initialize();
}

Tagged::~Tagged() {
	for (Vertex* v : owned)
		delete v;
}
