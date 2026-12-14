#include "TCollector.hpp"

#include <iostream>
#include <mpi.h>

TCollector::TCollector(int tag, int rank, int worldSize, Config& cfg, bool ratio)
		: TVertex(tag, rank, worldSize, cfg, "collector"), ratio(ratio), sequence(cfg.windowSequence()),
		  expectedWindows(sequence.size()) {
	pthread_mutex_init(&lock, NULL);
	if (rank == 0) {
		results.open(cfg.outDir + "/results.tsv");
		if (!results)
			tagAbort("cannot write to OUT_DIR");
		results << (cfg.multiWindow ? "query\twindow" : "window") << (ratio ? "\tkey\tclicks\tviews\tratio\tmax_event_time\n" : "\tkey\tkind\tcount\tmax_event_time\n");
	}
	if (rank == 0 && cfg.debug) {
		releases.open(cfg.outDir + "/releases.tsv");
		if (!releases)
			tagAbort("cannot write to OUT_DIR");
		releases << "order\twindow\tsink_rank\tcomplete_ms\trelease_ms\trows\tlast_event_pt_ms\tlatency_ms\tquery\n";
	}
}

void TCollector::write(int64_t w, const Done& d) {
	long now = cfg.clock(); // release = the moment the result is written out
	++order;
	for (const std::string& line : d.rows)
		results << cfg.windowCols(w) << '\t' << line << '\n';
	if (d.pt >= 0 && !cfg.isLastWindow(w)) {
		latencySum += now - d.pt;
		latencyN++;
	}
	if (!cfg.debug)
		return;
	releases << order << '\t' << w << '\t' << d.sender << '\t' << d.completeMs << '\t' << now << '\t'
			 << d.rows.size() << '\t' << d.pt << '\t';
	if (d.pt >= 0)
		releases << now - d.pt;
	releases << '\t' << cfg.queryNo(w) << '\n';
	cout << "RELEASED window " << w << " (" << order << "/" << expectedWindows << ") from rank " << d.sender << endl;
}

void TCollector::process(Message* m) {
	pthread_mutex_lock(&lock);
	for (const RecordView& r : parseRecords(m->buffer, m->size, ratio ? sizeof(RatioRow) : sizeof(Agg))) {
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
			d.rows.push_back(ratio ? tsvLine(rowAt<RatioRow>(r, i)) : tsvLine(rowAt<Agg>(r, i)));
		if (cfg.release == "ordered") { // Hewmeld: window w waits for every earlier window
			pending[r.h.w] = move(d);
			while (nextIdx < sequence.size() && pending.count(sequence[nextIdx])) {
				auto it = pending.find(sequence[nextIdx++]);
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
				 << (latencyN ? latencySum / latencyN : 0) << " ms" << endl;
		cout.flush();
		MPI_Abort(MPI_COMM_WORLD, 0); // AIR has no shutdown path (decision W3)
	}
	pthread_mutex_unlock(&lock);
}
