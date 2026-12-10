#include "TCollector.hpp"

#include <iostream>
#include <mpi.h>

TCollector::TCollector(int tag, int rank, int worldSize, Config& cfg)
		: TVertex(tag, rank, worldSize, cfg, "collector"), expectedWindows(cfg.windowCount()),
		  nextWindow(cfg.firstWindow()) {
	pthread_mutex_init(&lock, NULL);
	if (rank == 0) {
		results.open(cfg.outDir + "/results.tsv");
		if (!results)
			tagAbort("cannot write to OUT_DIR");
		results << "window\tkey\tkind\tcount\tmax_event_time\n";
	}
	if (rank == 0 && cfg.debug) {
		releases.open(cfg.outDir + "/releases.tsv");
		if (!releases)
			tagAbort("cannot write to OUT_DIR");
		releases << "order\twindow\tsink_rank\tcomplete_ms\trelease_ms\trows\tlast_event_pt_ms\tlatency_ms\n";
	}
}

void TCollector::write(int64_t w, const Done& d) {
	long now = cfg.clock(); // release = the moment the result is written out
	++order;
	for (const Agg& a : d.rows)
		results << w << '\t' << a.key << '\t' << a.kind << '\t' << a.count << '\t' << a.maxTs << '\n';
	if (d.pt >= 0 && w != cfg.lastWindow()) { // latency = release - processing time of the window's last event; empty windows and the last window are excluded
		latencySum += now - d.pt;
		latencyN++;
	}
	if (!cfg.debug)
		return;
	releases << order << '\t' << w << '\t' << d.sender << '\t' << d.completeMs << '\t' << now << '\t'
			 << d.rows.size() << '\t' << d.pt << '\t';
	if (d.pt >= 0)
		releases << now - d.pt;
	releases << '\n';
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
				 << (latencyN ? latencySum / latencyN : 0) << " ms over " << latencyN << " non-empty windows (last window excluded)" << endl;
		cout.flush();
		MPI_Abort(MPI_COMM_WORLD, 0); // AIR has no shutdown path (decision W3)
	}
	pthread_mutex_unlock(&lock);
}
