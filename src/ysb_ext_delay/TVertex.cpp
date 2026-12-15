#include "TVertex.hpp"

#include <random>
#include <unistd.h>

void TVertex::send(Ready& ready) {
	for (auto& it : ready) {
		pthread_mutex_lock(&senderMutexes[it.first]);
		outMessages[it.first].push_back(it.second);
		pthread_cond_signal(&senderCondVars[it.first]);
		pthread_mutex_unlock(&senderMutexes[it.first]);
	}
	ready.clear();
}

// network delay per message at one stage, as in APT (DELAY_STAGE, DELAY_RANK, DELAY_MS, DELAY_MODE)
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
			if (!delayOnRelease)
				delayIfConfigured();
			process(m);
			delete m;
		}
		batch.clear();
	}
}
