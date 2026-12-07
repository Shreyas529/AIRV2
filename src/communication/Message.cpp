/**
 * Copyright (c) 2020 University of Luxembourg. All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are
 * permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice, this list of
 * conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright notice, this list
 * of conditions and the following disclaimer in the documentation and/or other materials
 * provided with the distribution.
 * 3. Neither the name of the copyright holder nor the names of its contributors may be
 * used to endorse or promote products derived from this software without specific prior
 * written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE UNIVERSITY OF LUXEMBOURG AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
 * OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL
 * THE UNIVERSITY OF LUXEMBOURG OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
 * OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR
 * TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE,
 * EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 **/

/*
 * Message.cpp
 *
 *  Created on: Nov 27, 2017
 *      Author: martin.theobald, amal.tawakuli, vinu.venugopal
 */

#include "Message.hpp"

#include <cstdlib>
#include <cstring>
#include <iostream>
#include <mpi.h>

using namespace std;

Message::Message() : Window(MESSAGE_SIZE)
{
	this->wrapper_length = 0;
}

Message::Message(int capacity) : Window(capacity)
{
	this->wrapper_length = 0;
}

Message::Message(int capacity, int wrapper_length) : Window(capacity + sizeof(int) + wrapper_length * sizeof(WrapperUnit))
{
	this->wrapper_length = wrapper_length;
}

Message::~Message()
{
	// cout << "DELETE MESSAGE [" << capacity << "]." << endl;
}

Header makeHeader(int sender, uint64_t a, int e, int64_t den, int64_t w, int nrows) {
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

[[noreturn]] void tagAbort(const char* why) {
	cerr << "TAGGING ABORT: " << why << endl;
	MPI_Abort(MPI_COMM_WORLD, 2);
	abort();
}

vector<RecordView> parseRecords(const char* buf, int size, int rowBytes) {
	vector<RecordView> out;
	int n;
	memcpy(&n, buf, sizeof(int));
	int off = sizeof(int);
	for (int i = 0; i < n; i++) {
		RecordView r;
		memcpy(&r.h, buf + off, sizeof(Header));
		off += sizeof(Header);
		r.rows = buf + off;
		off += r.h.nrows * rowBytes;
		if (off > size)
			tagAbort("malformed message");
		out.push_back(r);
	}
	return out;
}

static void seal(Message* m, int count) { memcpy(m->buffer, &count, sizeof(int)); }

void Outbox::put(int channel, const Header& h, const void* rows, int rowBytes, vector<pair<int, Message*>>& ready) {
	int bytes = sizeof(Header) + h.nrows * rowBytes;
	if (bytes + (int)sizeof(int) > (int)MESSAGE_SIZE)
		tagAbort("record larger than a message");
	Slot& s = slots[channel];
	if (s.msg && s.msg->size + bytes > s.msg->capacity) {
		seal(s.msg, s.count);
		ready.push_back(make_pair(channel, s.msg));
		s.msg = nullptr;
	}
	if (!s.msg) {
		long cap = sizeof(int) + (long)batchSize * bytes;
		s.msg = new Message((int)max((long)bytes + (long)sizeof(int), min(cap, (long)MESSAGE_SIZE)));
		s.msg->size = sizeof(int);
		s.count = 0;
	}
	memcpy(s.msg->buffer + s.msg->size, &h, sizeof(Header));
	s.msg->size += sizeof(Header);
	if (h.nrows > 0) {
		memcpy(s.msg->buffer + s.msg->size, rows, h.nrows * rowBytes);
		s.msg->size += h.nrows * rowBytes;
	}
	if (++s.count >= batchSize) {
		seal(s.msg, s.count);
		ready.push_back(make_pair(channel, s.msg));
		s.msg = nullptr;
	}
}

void Outbox::takeAll(vector<pair<int, Message*>>& ready) {
	for (auto& it : slots)
		if (it.second.msg) {
			seal(it.second.msg, it.second.count);
			ready.push_back(make_pair(it.first, it.second.msg));
			it.second.msg = nullptr;
		}
}
