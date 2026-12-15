#ifndef YSB_EXT_DELAY_TVERTEX_HPP_
#define YSB_EXT_DELAY_TVERTEX_HPP_

#include <cstring>
#include <string>
#include <vector>

#include "../dataflow/Vertex.hpp"
#include "Config.hpp"

typedef std::vector<std::pair<int, Message*>> Ready;

template <class T> T rowAt(const RecordView& r, int i) {
	T x;
	memcpy(&x, r.rows + i * sizeof(T), sizeof(T));
	return x;
}

// base of the tagged operators: drains each input channel and hands every message to process()
class TVertex : public Vertex {
public:
	Config& cfg;
	std::string stage; // name matched against DELAY_STAGE
	bool delayOnRelease = false;

	TVertex(int tag, int rank, int worldSize, Config& cfg, const std::string& stage)
			: Vertex(tag, rank, worldSize), cfg(cfg), stage(stage) {}
	int sid() const { return tag * 1000 + rank; }
	int chan(int nextIdx, int dst) const { return nextIdx * worldSize + dst; }
	void send(Ready& ready);
	void delayIfConfigured();
	void streamProcess(int channel) override;
	virtual void process(Message* m) = 0;
};

#endif
