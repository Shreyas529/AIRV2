#ifndef USECASES_TAGGED_HPP_
#define USECASES_TAGGED_HPP_

#include <string>

#include "../dataflow/Dataflow.hpp"

// dataflows of the per-event tagging extension: TYSB, TSliding, TFlatMap, TSplit, TJoin, TYSBM, TMultiQuery
class Tagged : public Dataflow {
public:
	explicit Tagged(const std::string& name);
	~Tagged() override;
	static bool known(const std::string& name);

private:
	std::vector<Vertex*> owned;
	Vertex* keep(Vertex* v);
};

#endif
