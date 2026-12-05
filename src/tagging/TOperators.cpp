#include "TOperators.hpp"

#include <climits>
#include <cstdio>
#include <iostream>
#include <mpi.h>
#include <random>
#include <tuple>
#include <unistd.h>

template <class T> static T rowAt(const RecordView& r, int i) {
	T x;
	memcpy(&x, r.rows + i * sizeof(T), sizeof(T));
	return x;
}

// Algorithm 1 line 3: a header for a released window must not occur (Def. 4, Claim 1); only connectors drop
static void warnDiscard(const char* who, long n) {
	if (n > 0) {
		cerr << "ERROR: " << who << " got a header for an already released window" << endl;
		tagAbort("header after release");
	}
}

TVertex::TVertex(int tag, int rank, int worldSize, const string& stage)
		: Vertex(tag, rank, worldSize), cfg(Config::get()), stage(stage) {
	pthread_mutex_init(&lock, NULL);
}

Header TVertex::header(int sender, uint64_t a, int e, int64_t den, int64_t w, int nrows) {
	Header h;
	memset(&h, 0, sizeof(h));
	h.sender = sender;
	h.a = a;
	h.e = e;
	h.den = den;
	h.w = w;
	h.nrows = nrows;
	h.pt = -1;
	return h;
}

void TVertex::send(Ready& ready) {
	for (auto& it : ready) {
		pthread_mutex_lock(&senderMutexes[it.first]);
		outMessages[it.first].push_back(it.second);
		pthread_cond_signal(&senderCondVars[it.first]);
		pthread_mutex_unlock(&senderMutexes[it.first]);
	}
	ready.clear();
}

void TVertex::delayIfConfigured() {
	if (cfg.delayMs <= 0 || cfg.delayStage != stage || (cfg.delayRank >= 0 && cfg.delayRank != rank))
		return;
	if (cfg.delayMode == "fixed") {
		usleep(cfg.delayMs * 1000);
		return;
	}
	thread_local std::mt19937 rng(std::random_device{}()); // APT: rand() % 1000 ms per message
	usleep(std::uniform_int_distribution<long>(0, cfg.delayMs - 1)(rng) * 1000);
}

void TVertex::streamProcess(int channel) {
	list<Message*> batch;
	while (ALIVE) {
		pthread_mutex_lock(&listenerMutexes[channel]);
		while (inMessages[channel].empty())
			pthread_cond_wait(&listenerCondVars[channel], &listenerMutexes[channel]);
		batch.splice(batch.end(), inMessages[channel]);
		pthread_mutex_unlock(&listenerMutexes[channel]);
		for (Message* m : batch) {
			delayIfConfigured();
			process(m);
			delete m;
		}
		batch.clear();
	}
}

AdMap::AdMap() {
	ifstream in(Config::get().mappingFile);
	if (!in)
		tagAbort("cannot open MAPPING_FILE");
	for (string line; getline(in, line);)
		if (line.size() >= 76)
			adToCampaign[line.substr(1, 36)] = stol(line.substr(40, 36), nullptr, 16);
}

long AdMap::campaign(const char* adId) const {
	auto it = adToCampaign.find(string(adId, strnlen(adId, 36)));
	return it == adToCampaign.end() ? -1 : it->second;
}

// ---------------- connector ----------------

TConnector::TConnector(int tag, int rank, int worldSize, bool routeByOwner)
		: TVertex(tag, rank, worldSize, "connector"), routeByOwner(routeByOwner), outbox(Config::get().batchSize) {
	strategy = makeCloseStrategy();
	firstUnit = cfg.firstWindow();
	lastUnit = cfg.lastWindow();
	nextOpen = firstUnit;
	tagged.assign(lastUnit - firstUnit + 1, 0);
	dropped.open(cfg.outDir + "/dropped_" + to_string(rank) + ".tsv");
	closes.open(cfg.outDir + "/closes_" + to_string(rank) + ".tsv");
	if (!dropped || !closes)
		tagAbort("cannot write to OUT_DIR");
	dropped << "event_time\tunit\tevent_type\tad_id\treason\n";
	closes << "unit\ttagged\tclose_ms\twatermark\tlast_event_pt_ms\n";
	lastPt.assign(lastUnit - firstUnit + 1, -1);
	MPI_Barrier(MPI_COMM_WORLD); // one processing-time origin for every rank, so latencies compare across ranks
	long w0 = nowMs();
	MPI_Bcast(&w0, 1, MPI_LONG, 0, MPI_COMM_WORLD);
	cfg.wall0 = w0;
}

TConnector::~TConnector() { delete strategy; }

int TConnector::dest(long unit) const { return routeByOwner ? (int)(unit % worldSize) : rank; }

void TConnector::onEvent(const EventDG& ev, Ready& ready) {
	long t = cfg.clock();
	tLast = t;
	vector<long> ws = cfg.windowsOf(ev.event_time);
	if (ws.empty())
		dropped << ev.event_time << "\t-1\t" << ev.event_type << '\t' << ev.ad_id << "\toutside\n";
	long first = -1;
	for (long w : ws) { // one tag per (event, window), Algorithm 2
		if (w < nextOpen) {
			dropped << ev.event_time << '\t' << w << '\t' << ev.event_type << '\t' << ev.ad_id << "\tclosed\n";
			continue;
		}
		if (first < 0)
			first = w;
		tagged[w - firstUnit]++;
		lastPt[w - firstUnit] = t;
	}
	if (first >= 0) { // the open windows are consecutive: one record carries all their headers and one payload
		Header h = header(sid(), 1, 0, OPEN, first, 1);
		h.span = ws.back() - first;
		h.pt = t;
		if (routeByOwner && h.span > 0)
			tagAbort("owner routing needs one window per event");
		outbox.put(chan(0, dest(first)), h, &ev, sizeof(EventDG), ready);
	}
	strategy->onEvent(ev.event_time, t); // tag first, then move W (Section 4)
	closeUpTo(ready);
}

void TConnector::closeUpTo(Ready& ready) {
	bool closed = false;
	while (nextOpen <= lastUnit && strategy->canClose(cfg.windowEnd(nextOpen))) {
		long k = tagged[nextOpen - firstUnit];
		Header h = k == 0 ? header(sid(), 1, 0, 1, nextOpen, 0) : header(sid(), 0, 0, k, nextOpen, 0);
		outbox.put(chan(0, dest(nextOpen)), h, nullptr, 0, ready);
		closes << nextOpen << '\t' << k << '\t' << cfg.clock() << '\t' << strategy->watermark() << '\t'
			   << lastPt[nextOpen - firstUnit] << '\n';
		nextOpen++;
		closed = true;
	}
	if (closed)
		outbox.takeAll(ready);
	if (nextOpen > lastUnit && !finished) {
		finished = true; // logs are complete before the last residue leaves
		dropped.close();
		closes.close();
	}
}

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
	FILE* f = fopen(cfg.dataFile.c_str(), "rb");
	if (!f)
		tagAbort("cannot open DATA_FILE");
	pthread_mutex_lock(&lock);
	tLast = cfg.clock();
	pthread_mutex_unlock(&lock);
	pthread_t timer;
	pthread_create(&timer, NULL, &TConnector::timerThread, this);

	const int REC = 136;
	vector<char> buf((size_t)cfg.readBatch * REC);
	long row = 0;
	size_t n;
	while ((n = fread(buf.data(), REC, cfg.readBatch, f)) > 0) {
		Ready ready;
		pthread_mutex_lock(&lock);
		for (size_t j = 0; j < n; j++, row++) {
			if (row % worldSize != rank)
				continue;
			EventDG ev;
			const char* b = buf.data() + j * REC;
			memcpy(&ev.event_time, b, 8);
			memcpy(ev.event_type, b + 8, 9);
			memcpy(ev.ad_id, b + 17, 37);
			memcpy(ev.userid_pageid_ipaddress, b + 54, 82);
			onEvent(ev, ready);
		}
		pthread_mutex_unlock(&lock);
		send(ready);
	}
	fclose(f);
	cout << "CONNECTOR " << rank << ": read " << row << " records, kept " << (row + worldSize - 1 - rank) / worldSize
		 << endl;
	pthread_join(timer, NULL);
}

// ---------------- mass-keeping operators ----------------

static bool isType(const EventDG& ev, const char* t) { return strncmp(ev.event_type, t, 9) == 0; }

void TFilter::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		Header h = r.h;
		EventDG ev;
		bool keep = h.nrows == 1 && (ev = rowAt<EventDG>(r, 0), isType(ev, "click"));
		h.nrows = keep ? 1 : 0; // a filtered event still sends its header
		ob.put(chan(0, rank), h, keep ? &ev : nullptr, sizeof(EventDG), ready);
	}
	ob.takeAll(ready);
	send(ready);
}

void TMap::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		Header h = r.h;
		KV kv;
		if (h.nrows == 1) {
			EventDG ev = rowAt<EventDG>(r, 0);
			kv.key = ads.campaign(ev.ad_id);
			kv.kind = kind;
			kv.ts = ev.event_time;
		}
		ob.put(chan(0, rank), h, &kv, sizeof(KV), ready);
	}
	ob.takeAll(ready);
	send(ready);
}

void TFlatMap::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		if (r.h.nrows == 0) { // header only or residue: not split (Section 5.1)
			ob.put(chan(0, rank), r.h, nullptr, sizeof(KV), ready);
			continue;
		}
		EventDG ev = rowAt<EventDG>(r, 0);
		const int parts = 3; // user id, page id, ip address
		for (int i = 0; i < parts; i++) {
			Header h = r.h;
			uint64_t a;
			int e;
			splitNumerator(r.h.a, r.h.e, parts, i, a, e);
			h.a = a;
			h.e = e;
			KV kv = {0, i, ev.event_time};
			ob.put(chan(0, rank), h, &kv, sizeof(KV), ready);
		}
	}
	ob.takeAll(ready);
	send(ready);
}

void TSplit::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		int branch = -1;
		EventDG ev;
		if (r.h.nrows == 1) {
			ev = rowAt<EventDG>(r, 0);
			branch = isType(ev, "click") ? 0 : isType(ev, "view") ? 1 : -1;
		}
		if (!sameSink) { // branches reach different generators: copy the header (Table 1)
			for (int b = 0; b < 2; b++) {
				Header h = r.h;
				h.nrows = b == branch ? 1 : 0;
				ob.put(chan(b, rank), h, &ev, sizeof(EventDG), ready);
			}
		} else if (branch < 0) { // no payload for any branch: whole header down one branch (decision 10)
			Header h = r.h;
			h.nrows = 0;
			ob.put(chan(0, rank), h, nullptr, sizeof(EventDG), ready);
		} else { // split the numerator into 2 parts; the matching branch carries the payload
			for (int b = 0; b < 2; b++) {
				Header h = r.h;
				uint64_t a;
				int e;
				splitNumerator(r.h.a, r.h.e, 2, b == branch ? 0 : 1, a, e);
				h.a = a;
				h.e = e;
				h.nrows = b == branch ? 1 : 0;
				ob.put(chan(b, rank), h, &ev, sizeof(EventDG), ready);
			}
		}
	}
	ob.takeAll(ready);
	send(ready);
}

void addRows(AggTable& t, const char* rows, int n) {
	for (int i = 0; i < n; i++) {
		Agg a;
		memcpy(&a, rows + i * sizeof(Agg), sizeof(Agg));
		auto& v = t[make_pair(a.key, a.kind)];
		v.first += a.count;
		v.second = max(v.second, a.maxTs);
	}
}

vector<Agg> toRows(const AggTable& t) {
	vector<Agg> rows;
	for (auto& it : t)
		rows.push_back(Agg{it.first.first, it.first.second, it.second.first, it.second.second});
	return rows;
}

void TPartialAgg::process(Message* m) {
	struct Group {
		Sum sum;
		int64_t den = OPEN;
		int64_t pt = -1;
	};
	map<pair<int32_t, int64_t>, Group> groups; // (sender, window): merged headers
	// payload added once per event, keyed (sender, slice, first window k0); window w takes the slices it
	// covers with k0 <= w, so an event dropped from a closed window never reaches it (APT 5.2 slices)
	map<tuple<int32_t, int64_t, int64_t>, AggTable> slices;
	long g = cfg.sliceMs();
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(KV))) {
		for (int64_t w = r.h.w; w <= r.h.w + r.h.span; w++) {
			Group& gr = groups[make_pair(r.h.sender, w)];
			gr.sum.addNum(r.h.a, r.h.e);
			if (r.h.den != OPEN)
				gr.den = r.h.den;
			gr.pt = max(gr.pt, r.h.pt);
		}
		for (int i = 0; i < r.h.nrows; i++) {
			KV kv = rowAt<KV>(r, i);
			auto& v = slices[make_tuple(r.h.sender, kv.ts / g, r.h.w)][make_pair(kv.key, kv.kind)];
			v.first++;
			v.second = max(v.second, kv.ts);
		}
	}
	Outbox ob(INT_MAX);
	Ready ready;
	for (auto& it : groups) {
		Sum& s = it.second.sum;
		while (s.E > 0 && (s.M & 1) == 0) {
			s.M >>= 1;
			s.E--;
		}
		if (s.M >> 64)
			tagAbort("merged numerator exceeds 64 bits");
		int32_t sender = it.first.first;
		int64_t w = it.first.second;
		AggTable t;
		for (auto& sl : slices) {
			if (get<0>(sl.first) != sender || get<2>(sl.first) > w || !cfg.windowHasSlice(w, get<1>(sl.first)))
				continue;
			for (auto& kv : sl.second) {
				auto& v = t[kv.first];
				v.first += kv.second.first;
				v.second = max(v.second, kv.second.second);
			}
		}
		vector<Agg> rows = toRows(t);
		Header h = header(sender, (uint64_t)s.M, s.E, it.second.den, w, rows.size());
		h.pt = it.second.pt;
		ob.put(chan(0, (int)(w % worldSize)), h, rows.data(), sizeof(Agg), ready);
	}
	ob.takeAll(ready);
	send(ready);
}

// ---------------- generators and sinks ----------------

static void releaseToCollector(TVertex* v, int64_t w, const AggTable& t, int64_t pt, Outbox& ob, Ready& ready) {
	vector<Agg> rows = toRows(t);
	// collector records: sender = sink rank, a = release processing time, pt = last event's processing time
	Header h = TVertex::header(v->rank, (uint64_t)v->cfg.clock(), 0, 1, w, rows.size());
	h.pt = pt;
	ob.put(v->chan(0, 0), h, rows.data(), sizeof(Agg), ready);
}

void TCountSink::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(Agg))) {
		if (tracker.isReleased(r.h.w)) {
			tracker.add(r.h);
			warnDiscard("sink", tracker.discarded);
			continue;
		}
		AggTable& t = results[r.h.w];
		addRows(t, r.rows, r.h.nrows);
		auto pt = lastPt.emplace(r.h.w, -1).first;
		pt->second = max(pt->second, r.h.pt);
		if (tracker.add(r.h)) {
			releaseToCollector(this, r.h.w, t, pt->second, ob, ready);
			results.erase(r.h.w);
			lastPt.erase(pt);
		}
	}
	pthread_mutex_unlock(&lock);
	ob.takeAll(ready);
	send(ready);
}

void TAggGen::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(Agg))) {
		if (tracker.isReleased(r.h.w)) {
			tracker.add(r.h);
			warnDiscard("aggregation generator", tracker.discarded);
			continue;
		}
		AggTable& t = results[r.h.w];
		addRows(t, r.rows, r.h.nrows);
		auto pt = lastPt.emplace(r.h.w, -1).first;
		pt->second = max(pt->second, r.h.pt);
		if (!tracker.add(r.h))
			continue;
		vector<Agg> rows = toRows(t);
		long mres = rows.size();
		// results sent only when complete, with the known count m; m = 0 sends 1/1 without payload
		Header h = header(sid(), mres > 0 ? mres : 1, 0, mres > 0 ? mres : 1, r.h.w, mres);
		h.pt = pt->second;
		ob.put(chan(0, rank), h, rows.data(), sizeof(Agg), ready);
		results.erase(r.h.w);
		lastPt.erase(pt);
	}
	pthread_mutex_unlock(&lock);
	ob.takeAll(ready);
	send(ready);
}

void TStreamJoin::process(Message* m) {
	Outbox ob(INT_MAX);
	Ready ready;
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(EventDG))) {
		int64_t w = r.h.w;
		if (tracker.isReleased(w)) {
			tracker.add(r.h);
			warnDiscard("join", tracker.discarded);
			continue;
		}
		State& st = windows[w];
		st.pt = max(st.pt, r.h.pt);
		if (r.h.nrows == 1) {
			EventDG ev = rowAt<EventDG>(r, 0);
			string ad(ev.ad_id, strnlen(ev.ad_id, 36));
			bool click = isType(ev, "click"), view = isType(ev, "view");
			if (click || view) {
				vector<int64_t>& other = click ? st.views[ad] : st.clicks[ad];
				vector<KV> rows;
				long c = ads.campaign(ev.ad_id);
				for (int64_t ts : other)
					rows.push_back(KV{c, 0, max(ts, ev.event_time)});
				(click ? st.clicks[ad] : st.views[ad]).push_back(ev.event_time);
				if (!rows.empty()) { // outputs leave immediately with ⊥ (Section 5.3)
					Header h = header(sid(), rows.size(), 0, OPEN, w, rows.size());
					h.pt = st.pt;
					ob.put(chan(0, rank), h, rows.data(), sizeof(KV), ready);
					st.outputs += rows.size();
				}
			}
		}
		if (tracker.add(r.h)) {
			long mres = st.outputs;
			Header h = mres > 0 ? header(sid(), 0, 0, mres, w, 0) : header(sid(), 1, 0, 1, w, 0);
			h.pt = st.pt;
			ob.put(chan(0, rank), h, nullptr, sizeof(KV), ready);
			windows.erase(w);
		}
	}
	pthread_mutex_unlock(&lock);
	ob.takeAll(ready);
	send(ready);
}

// ---------------- collector ----------------

TCollector::TCollector(int tag, int rank, int worldSize)
		: TVertex(tag, rank, worldSize, "collector"), expectedWindows(Config::get().windowCount()),
		  nextWindow(Config::get().firstWindow()) {
	if (rank == 0) {
		results.open(cfg.outDir + "/results.tsv");
		releases.open(cfg.outDir + "/releases.tsv");
		if (!results || !releases)
			tagAbort("cannot write to OUT_DIR");
		results << "window\tkey\tkind\tcount\tmax_event_time\n";
		releases << "order\twindow\tsink_rank\tcomplete_ms\trelease_ms\trows\tlast_event_pt_ms\tlatency_ms\n";
	}
}

void TCollector::write(int64_t w, const Done& d) {
	long now = cfg.clock(); // release = the moment the result is written out
	releases << ++order << '\t' << w << '\t' << d.sender << '\t' << d.completeMs << '\t' << now << '\t'
			 << d.rows.size() << '\t' << d.pt << '\t';
	if (d.pt >= 0) { // latency = release - processing time of the window's last event; empty windows have none
		releases << now - d.pt;
		latencySum += now - d.pt;
		latencyN++;
	}
	releases << '\n';
	for (const Agg& a : d.rows)
		results << w << '\t' << a.key << '\t' << a.kind << '\t' << a.count << '\t' << a.maxTs << '\n';
	cout << "RELEASED window " << w << " (" << order << "/" << expectedWindows << ") from rank " << d.sender << endl;
}

void TCollector::process(Message* m) {
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, sizeof(Agg))) {
		if (seen.count(r.h.w)) {
			cerr << "ERROR: window " << r.h.w << " released twice" << endl;
			tagAbort("window released twice");
		}
		seen.insert(r.h.w);
		Done d;
		d.sender = r.h.sender;
		d.completeMs = (long)r.h.a;
		d.pt = r.h.pt;
		for (int i = 0; i < r.h.nrows; i++)
			d.rows.push_back(rowAt<Agg>(r, i));
		if (cfg.release == "ordered") { // Hewmeld: window w waits for every earlier window
			pending[r.h.w] = move(d);
			for (auto it = pending.find(nextWindow); it != pending.end(); it = pending.find(++nextWindow)) {
				write(it->first, it->second);
				pending.erase(it);
			}
		} else {
			write(r.h.w, d);
		}
	}
	if (order == expectedWindows) {
		results.close();
		releases.close();
		cout << "ALL " << expectedWindows << " WINDOWS RELEASED (" << cfg.release << "), ENDING RUN; AVG LATENCY "
			 << (latencyN ? latencySum / latencyN : 0) << " ms over " << latencyN << " non-empty windows" << endl;
		cout.flush();
		MPI_Abort(MPI_COMM_WORLD, 0); // AIR has no shutdown path (decision W3)
	}
	pthread_mutex_unlock(&lock);
}
