#ifndef YSB_EXT_DELAY_TMAP_HPP_
#define YSB_EXT_DELAY_TMAP_HPP_

#include <unordered_map>

#include "Rows.hpp"
#include "TVertex.hpp"

// ad id -> campaign id, from MAPPING_FILE
struct AdMap {
	std::unordered_map<std::string, long> adToCampaign;
	explicit AdMap(const std::string& mappingFile);
	long campaign(const char* adId) const;
};

// EventDG -> KV(campaign, kind, event time); copies the header (mass-keeping)
class TMap : public TVertex {
public:
	AdMap ads;
	int kind;
	TMap(int tag, int rank, int worldSize, Config& cfg, int kind)
			: TVertex(tag, rank, worldSize, cfg, "map"), ads(cfg.mappingFile), kind(kind) {}
	void process(Message* m) override;
};

#endif
