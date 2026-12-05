#ifndef TAGGING_TOPERATORS_HPP_
#define TAGGING_TOPERATORS_HPP_

#include <fstream>
#include <map>
#include <pthread.h>

#include "../dataflow/Vertex.hpp"
#include "CloseStrategy.hpp"
#include "Tagging.hpp"

typedef vector<pair<int, Message*>> Ready;

class TVertex : public Vertex {
public:
	Config& cfg;
	pthread_mutex_t lock;
	string stage;

	TVertex(int tag, int rank, int worldSize, const string& stage);
	int sid() const { return tag * 1000 + rank; }
	int chan(int nextIdx, int dst) const { return nextIdx * worldSize + dst; }
	void send(Ready& ready);
	void delayIfConfigured();
	void streamProcess(int channel) override;
	virtual void process(Message* m) = 0;
	static Header header(int sender, uint64_t a, int e, int64_t den, int64_t w, int nrows);
};

struct AdMap {
	unordered_map<string, long> adToCampaign;
	AdMap();
	long campaign(const char* adId) const;
};

// connector c: Algorithms 2 and 3, Definitions 5 and 6
class TConnector : public TVertex {
public:
	bool routeByOwner;
	CloseStrategy* strategy = nullptr;
	Outbox outbox;
	vector<long> tagged;
	vector<long> lastPt; // processing time of the last event tagged per window
	long nextOpen, lastUnit, firstUnit, tLast = 0;
	bool finished = false;
	ofstream dropped, closes;

	TConnector(int tag, int rank, int worldSize, bool routeByOwner);
	~TConnector() override;
	void streamProcess(int channel) override;
	void process(Message*) override {}

private:
	int dest(long unit) const;
	void onEvent(const EventDG& ev, Ready& ready);
	void closeUpTo(Ready& ready);
	static void* timerThread(void* self);
};

class TFilter : public TVertex {
public:
	TFilter(int tag, int rank, int worldSize) : TVertex(tag, rank, worldSize, "filter") {}
	void process(Message* m) override;
};

class TMap : public TVertex {
public:
	AdMap ads;
	int kind;
	TMap(int tag, int rank, int worldSize, int kind) : TVertex(tag, rank, worldSize, "map"), kind(kind) {}
	void process(Message* m) override;
};

class TFlatMap : public TVertex {
public:
	TFlatMap(int tag, int rank, int worldSize) : TVertex(tag, rank, worldSize, "flatmap") {}
	void process(Message* m) override;
};

// predicate split on event type: branch 0 = click, branch 1 = view
class TSplit : public TVertex {
public:
	bool sameSink;
	TSplit(int tag, int rank, int worldSize, bool sameSink) : TVertex(tag, rank, worldSize, "split"), sameSink(sameSink) {}
	void process(Message* m) override;
};

// merges records of the same (sender, unit) within one message (Section 5.5) and routes by unit owner
class TPartialAgg : public TVertex {
public:
	TPartialAgg(int tag, int rank, int worldSize) : TVertex(tag, rank, worldSize, "partial") {}
	void process(Message* m) override;
};

typedef map<pair<int64_t, int64_t>, pair<int64_t, int64_t>> AggTable; // (key, kind) -> (count, maxTs)

void addRows(AggTable& t, const char* rows, int n);
vector<Agg> toRows(const AggTable& t);

// last-operator aggregation: the sink (Algorithm 1, Section 5.4)
class TCountSink : public TVertex {
public:
	Tracker tracker;
	unordered_map<int64_t, AggTable> results;
	unordered_map<int64_t, int64_t> lastPt;
	TCountSink(int tag, int rank, int worldSize, int expected)
			: TVertex(tag, rank, worldSize, "aggregate"), tracker(expected) {}
	void process(Message* m) override;
};

// aggregation generator (Section 5.4): sends each completed window's result to the same rank
class TAggGen : public TVertex {
public:
	Tracker tracker;
	unordered_map<int64_t, AggTable> results;
	unordered_map<int64_t, int64_t> lastPt;
	TAggGen(int tag, int rank, int worldSize, int expected)
			: TVertex(tag, rank, worldSize, "aggregate"), tracker(expected) {}
	void process(Message* m) override;
};

// windowed stream join of clicks and views on ad_id: a generator (Section 5.3)
class TStreamJoin : public TVertex {
public:
	AdMap ads;
	Tracker tracker;
	struct State {
		unordered_map<string, vector<int64_t>> clicks, views;
		long outputs = 0;
		int64_t pt = -1;
	};
	unordered_map<int64_t, State> windows;
	TStreamJoin(int tag, int rank, int worldSize, int expected)
			: TVertex(tag, rank, worldSize, "join"), tracker(expected) {}
	void process(Message* m) override;
};

// rank 0 writes results; RELEASE=apt writes each window on arrival, ordered (Hewmeld) in window order;
// ends the run when every window has been written
class TCollector : public TVertex {
public:
	struct Done {
		int sender;
		long completeMs, pt;
		vector<Agg> rows;
	};
	long expectedWindows, nextWindow, order = 0, latencySum = 0, latencyN = 0;
	unordered_set<int64_t> seen;
	map<int64_t, Done> pending;
	ofstream results, releases;
	TCollector(int tag, int rank, int worldSize);
	void process(Message* m) override;

private:
	void write(int64_t w, const Done& d);
};

#endif
