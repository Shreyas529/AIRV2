#include "TConnector.hpp"

#include <climits>
#include <cstdio>
#include <iostream>
#include <mpi.h>
#include <unistd.h>

#include "../close_strategy/AdwinStrategy.hpp"
#include "../close_strategy/BoundedOOO.hpp"

static CloseStrategy* makeStrategy(const Config& c) {
	if (c.watermark == "adwin")
		return new AdwinStrategy(c.adwinWarmup, c.adwinL, c.adwinDDelta, c.adwinBuckets, c.adwinInput == "ingestion");
	return new BoundedOOO(c.bMs);
}

TConnector::TConnector(int tag, int rank, int worldSize, Config& cfg)
		: TVertex(tag, rank, worldSize, cfg, "connector"), strategy(makeStrategy(cfg)), outbox(cfg.batchSize) {
	pthread_mutex_init(&lock, NULL);
	for (int q = 0; q < cfg.queryCount(); q++) {
		nextOpen.push_back(cfg.firstOf(q));
		tagged.emplace_back(cfg.lastOf(q) - cfg.firstOf(q) + 1, 0);
		lastPt.emplace_back(cfg.lastOf(q) - cfg.firstOf(q) + 1, -1);
	}
	if (cfg.debug) {
		dropped.open(cfg.outDir + "/dropped_" + to_string(rank) + ".tsv");
		closes.open(cfg.outDir + "/closes_" + to_string(rank) + ".tsv");
		if (!dropped || !closes)
			tagAbort("cannot write to OUT_DIR");
		dropped << "event_time\tunit\tevent_type\tad_id\treason\n";
		closes << "unit\ttagged\tclose_ms\twatermark\tlast_event_pt_ms\n";
	}
	long first = LONG_MAX;
	if (FILE* f = fopen(dataPath().c_str(), "rb")) {
		char rec[REC];
		if (fread(rec, REC, 1, f) == 1)
			memcpy(&first, rec + 136, 8);
		fclose(f);
	}
	MPI_Allreduce(&first, &cfg.pt0, 1, MPI_LONG, MPI_MIN, MPI_COMM_WORLD);
	MPI_Barrier(MPI_COMM_WORLD); // one processing-time origin for every rank, so latencies compare across ranks
	long w0 = nowMs();
	MPI_Bcast(&w0, 1, MPI_LONG, 0, MPI_COMM_WORLD);
	cfg.wall0 = w0;
}

TConnector::~TConnector() { delete strategy; }

string TConnector::dataPath() const {
	string path = cfg.dataFile;
	size_t ph = path.find("{rank}");
	if (ph != string::npos)
		path.replace(ph, 6, to_string(rank));
	return path;
}

void TConnector::onEvent(const EventDG& ev, long pt, Ready& ready) {
	long t = cfg.clock();
	tLast = t;
	int mask = 0;
	bool inside = false;
	for (int q = 0; q < cfg.queryCount(); q++) {
		long k = ev.event_time / cfg.sizeOf(q);
		if (k < cfg.firstOf(q) || k > cfg.lastOf(q))
			continue;
		inside = true;
		if (k < nextOpen[q]) { // late for (q, k): no header for it (Algorithm 2)
			if (cfg.debug)
				dropped << ev.event_time << '\t' << cfg.packed(q, k) << '\t' << ev.event_type << '\t' << ev.ad_id << "\tclosed\n";
			continue;
		}
		tagged[q][k - cfg.firstOf(q)]++;
		lastPt[q][k - cfg.firstOf(q)] = pt;
		mask |= 1 << q;
		if (!cfg.multiWindow) { // one query: one record for its window
			Header h = makeHeader(sid(), 1, 0, OPEN, k, 1);
			h.pt = pt;
			outbox.put(chan(0, rank), h, &ev, sizeof(EventDG), ready);
		}
	}
	if (cfg.multiWindow && mask) { // all queries: one record for the event's slice, tagged for every open query window
		Header h = makeHeader(sid(), 1, 0, OPEN, ev.event_time / cfg.sliceMs, 1);
		h.mask = mask;
		h.pt = pt;
		outbox.put(chan(0, rank), h, &ev, sizeof(EventDG), ready);
	}
	if (!inside && cfg.debug)
		dropped << ev.event_time << "\t-1\t" << ev.event_type << '\t' << ev.ad_id << "\toutside\n";
	strategy->onEvent(ev.event_time, t); // tag first, then move W (Section 4)
	closeUpTo(ready);
}

void TConnector::closeUpTo(Ready& ready) {
	bool closed = false, open = false;
	for (int q = 0; q < cfg.queryCount(); q++) {
		while (nextOpen[q] <= cfg.lastOf(q) && strategy->canClose(cfg.endOf(q, nextOpen[q]))) {
			long k = nextOpen[q], i = k - cfg.firstOf(q), n = tagged[q][i], w = cfg.packed(q, k);
			// residue: n > 0 sends (0,0)/n, n = 0 sends (1,0)/1
			Header h = n == 0 ? makeHeader(sid(), 1, 0, 1, w, 0) : makeHeader(sid(), 0, 0, n, w, 0);
			outbox.put(chan(0, rank), h, nullptr, 0, ready);
			if (cfg.debug)
				closes << w << '\t' << n << '\t' << cfg.clock() << '\t' << strategy->watermark() << '\t' << lastPt[q][i] << '\n';
			nextOpen[q]++;
			closed = true;
		}
		open |= nextOpen[q] <= cfg.lastOf(q);
	}
	if (closed)
		outbox.takeAll(ready);
	if (!open && !finished) {
		finished = true; // logs are complete before the last residue leaves
		dropped.close();
		closes.close();
	}
}

// periodic update every P_MS with the idle timeout TAU_MS (Algorithm 3)
void* TConnector::timerThread(void* self) {
	TConnector* c = (TConnector*)self;
	for (bool done = false; !done;) {
		usleep(c->cfg.pMs * 1000);
		Ready ready;
		pthread_mutex_lock(&c->lock);
		long t = c->cfg.clock();
		if (t - c->tLast >= c->cfg.tauMs)
			c->strategy->advanceTo(t - c->cfg.tauMs);
		c->closeUpTo(ready);
		c->outbox.takeAll(ready);
		done = c->finished;
		pthread_mutex_unlock(&c->lock);
		c->send(ready);
	}
	return NULL;
}

void TConnector::streamProcess(int) {
	bool perRank = cfg.dataFile.find("{rank}") != string::npos;
	FILE* f = fopen(dataPath().c_str(), "rb");
	if (!f)
		tagAbort("cannot open DATA_FILE");
	pthread_mutex_lock(&lock);
	tLast = cfg.clock();
	pthread_mutex_unlock(&lock);
	pthread_t timer;
	pthread_create(&timer, NULL, &TConnector::timerThread, this);

	vector<char> buf((size_t)cfg.readBatch * REC);
	long row = 0;
	size_t n;
	while ((n = fread(buf.data(), REC, cfg.readBatch, f)) > 0) {
		Ready ready;
		pthread_mutex_lock(&lock);
		for (size_t j = 0; j < n; j++, row++) {
			if (!perRank && row % worldSize != rank)
				continue;
			EventDG ev;
			const char* b = buf.data() + j * REC;
			memcpy(&ev.event_time, b, 8);
			memcpy(ev.event_type, b + 8, 9);
			memcpy(ev.ad_id, b + 17, 37);
			memcpy(ev.userid_pageid_ipaddress, b + 54, 82);
			long pt;
			memcpy(&pt, b + 136, 8);
			long wait = pt - cfg.clock();
			if (wait > 0) {
				pthread_mutex_unlock(&lock);
				send(ready);
				usleep(wait * 1000);
				pthread_mutex_lock(&lock);
			}
			onEvent(ev, pt, ready);
		}
		pthread_mutex_unlock(&lock);
		send(ready);
	}
	fclose(f);
	if (cfg.debug)
		cout << "CONNECTOR " << rank << ": read " << row << " records, kept " << (perRank ? row : (row + worldSize - 1 - rank) / worldSize)
			 << endl;
	pthread_join(timer, NULL);
}
