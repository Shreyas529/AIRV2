#ifndef YSB_EXT_DELAY_TCONNECTOR_HPP_
#define YSB_EXT_DELAY_TCONNECTOR_HPP_

#include <fstream>
#include <pthread.h>

#include "../close_strategy/CloseStrategy.hpp"
#include "TVertex.hpp"

// connector c: reads the data file, tags each event and closes windows with its close strategy
// (Algorithms 2 and 3, Definitions 5 and 6)
class TConnector : public TVertex {
public:
	pthread_mutex_t lock; // the reader and the timer thread
	CloseStrategy* strategy;
	Outbox outbox;
	std::vector<std::vector<long>> tagged; // per query, per window: events tagged
	std::vector<std::vector<long>> lastPt; // per query, per window: processing time of the last event tagged
	std::vector<long> nextOpen; // per query: the first window not yet closed
	long tLast = 0;
	bool finished = false;
	std::ofstream dropped, closes;
	static const int REC = 144;

	TConnector(int tag, int rank, int worldSize, Config& cfg);
	~TConnector() override;
	void streamProcess(int channel) override;
	void process(Message*) override {}

private:
	std::string dataPath() const;
	void onEvent(const EventDG& ev, long pt, Ready& ready);
	void closeUpTo(Ready& ready);
	static void* timerThread(void* self);
};

#endif
