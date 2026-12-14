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
 * Message.hpp
 *
 *  Created on: Nov 27, 2017
 *      Author: martin.theobald, amal.tawakuli, vinu.venugopal
 */

#ifndef COMMUNICATION_MESSAGE_HPP_
#define COMMUNICATION_MESSAGE_HPP_

#include <cstdint>
#include <unordered_map>
#include <utility>
#include <vector>

#include "Window.hpp"

const static long MESSAGE_SIZE = DEFAULT_WINDOW_SIZE; // size in bytes

typedef struct WrapperUnit {
	long int window_start_time;
	int completeness_tag_numerator;
	int completeness_tag_denominator;
} WrapperUnit;

// container for incoming and outgoing messages, may optionally contain wrapper information as header
class Message: public Window {

public:

	int wrapper_length;

	Message();

	Message(int size);

	Message(int size, int wrapper_length);

	~Message();

};

// ---------------- completeness-tag header (tagging-watermark.tex, Definition "Header") ----------------

static const int64_t OPEN = -1; // the open denominator ⊥

// {sender c, numerator (a,e) = a*2^-e, denominator den, window w}, followed by nrows payload rows
struct Header {
	int32_t sender;
	int32_t e;
	uint64_t a;
	int64_t den;
	int64_t w;
	int32_t nrows;
	int32_t mask; // YSBMQ event record: bit q set = the event is tagged for query q (w is then its slice); 0 otherwise
	int64_t pt; // processing time of the latest event this record accounts for; -1 if none
};
static_assert(sizeof(Header) == 48, "mask must fit in the padding after nrows");

Header makeHeader(int sender, uint64_t a, int e, int64_t den, int64_t w, int nrows);

[[noreturn]] void tagAbort(const char* why);

// a message is [int count][Header rows]...
struct RecordView {
	Header h;
	const char* rows;
};

std::vector<RecordView> parseRecords(const char* buf, int size, int rowBytes);

// batches records per destination channel into Messages of [int count][records]
class Outbox {
public:
	struct Slot {
		Message* msg = nullptr;
		int count = 0;
	};
	std::unordered_map<int, Slot> slots;
	int batchSize;

	explicit Outbox(int batchSize) : batchSize(batchSize) {}
	// appends a record; Messages that are ready to send go to `ready` as (channel, Message)
	void put(int channel, const Header& h, const void* rows, int rowBytes, std::vector<std::pair<int, Message*>>& ready);
	void takeAll(std::vector<std::pair<int, Message*>>& ready);
};

#endif /* COMMUNICATION_MESSAGE_HPP_ */
