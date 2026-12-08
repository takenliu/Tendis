// Copyright (C) 2020 THL A29 Limited, a Tencent company.  All rights reserved.
// Please refer to the license text that comes with this tendis open source
// project for additional information.

#include <cinttypes>
#include <cmath>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "rocksdb/ldb_tool.h"
#include "rocksdb/utilities/ldb_cmd.h"
#include "rocksdb/utilities/ttl/db_ttl_impl.h"

#include "tendisplus/storage/record.h"
#include "tendisplus/storage/varint.h"
#include "tendisplus/utils/time.h"

using namespace ROCKSDB_NAMESPACE;
using namespace tendisplus;

class TScanCommand : public LDBCommand {
 public:
  static std::string Name() {
    return "tscan";
  }

  TScanCommand(const std::vector<std::string>& params,
               const std::map<std::string, std::string>& options,
               const std::vector<std::string>& flags);

  void DoCommand() override;

  static void Help(std::string& ret);

 private:
  void printLog(const std::string& value);

 private:
  std::string start_key_;
  std::string end_key_;
  bool start_key_specified_;
  bool end_key_specified_;
  int max_keys_scanned_;
  bool no_value_;
  bool print_log_;
};

static const std::string ARG_PRINT_LOG = "printlog";

TScanCommand::TScanCommand(const std::vector<std::string>& params,
                           const std::map<std::string, std::string>& options,
                           const std::vector<std::string>& flags)
  : LDBCommand(options,
               flags,
               true,
               BuildCmdLineOptions({ARG_TTL,
                                    ARG_NO_VALUE,
                                    ARG_HEX,
                                    ARG_KEY_HEX,
                                    ARG_TO,
                                    ARG_VALUE_HEX,
                                    ARG_FROM,
                                    ARG_TIMESTAMP,
                                    ARG_MAX_KEYS,
                                    ARG_TTL_START,
                                    ARG_TTL_END,
                                    ARG_PRINT_LOG})),
    start_key_specified_(false),
    end_key_specified_(false),
    max_keys_scanned_(-1),
    no_value_(false),
    print_log_(false) {
  auto itr = options.find(ARG_FROM);
  if (itr != options.end()) {
    start_key_ = itr->second;
    if (is_key_hex_) {
      start_key_ = HexToString(start_key_);
    }
    start_key_specified_ = true;
  }
  itr = options.find(ARG_TO);
  if (itr != options.end()) {
    end_key_ = itr->second;
    if (is_key_hex_) {
      end_key_ = HexToString(end_key_);
    }
    end_key_specified_ = true;
  }

  std::vector<std::string>::const_iterator vitr =
    std::find(flags.begin(), flags.end(), ARG_NO_VALUE);
  if (vitr != flags.end()) {
    no_value_ = true;
  }

  itr = options.find(ARG_MAX_KEYS);
  if (itr != options.end()) {
    try {
#if defined(CYGWIN)
      max_keys_scanned_ = strtol(itr->second.c_str(), 0, 10);
#else
      max_keys_scanned_ = std::stoi(itr->second);
#endif
    } catch (const std::invalid_argument&) {
      exec_state_ =
        LDBCommandExecuteResult::Failed(ARG_MAX_KEYS + " has an invalid value");
    } catch (const std::out_of_range&) {
      exec_state_ = LDBCommandExecuteResult::Failed(
        ARG_MAX_KEYS + " has a value out-of-range");
    }
  }

  vitr = std::find(flags.begin(), flags.end(), ARG_PRINT_LOG);
  if (vitr != flags.end()) {
    print_log_ = true;
  }
}

void TScanCommand::Help(std::string& ret) {
  ret.append(
    "\
usage:\n\
  /path/to/ldb_tendis --db=path --column_family=cf tscan [option]\n\
\n\
  ldb_tendis options:\n\
    --db=path\n\
          rocksdb dir path\n\
    --column_family=cf\n\
          'default' for data, 'binlog_cf' for binlog\n\
  tscan options:\n\
    --max_keys=key_num\n\
          at most key_num key outputed\n\
    --printlog\n\
          print additional binlog content if cf is binlog_cf\n\
\n\
output format:\n\
  type dbid primaryKey ttl valueLen fieldLen\n\
\n\
    type:\n\
      a for normal kv\n\
      H for hash\n\
      S for set\n\
      Z for zset\n\
      L for list\n\
      B for binlog\n\
    dbid:\n\
      redis dbid\n\
      (dbid for binlog is 4294967041)\n\
    primaryKey:\n\
      key name\n\
    ttl:\n\
      expire timestamp in millisecond(0 if not set ttl)\n\
    valueLen:\n\
      value length for normal kv or 0 for other data structs\n\
    fieldLen:\n\
      element number in data structs or 0 for normal key\n\
      binlog size for binlog\n\n\
  example:\n\
    (normal kv: set a b)\n\
      a 0 a 0 1 0\n\
    (list: lpush l1 a)\n\
      L 0 l1 0 0 1\n\
    (list: lpush l1 b)\n\
      L 0 l1 0 0 2\n\
    (list: lpush l1 x)\n\
      L 0 l1 0 0 3\n\n\
    (binlog for [set a b])\n\
      txnid:12 chunkid:15495 ts:1651829068877 cmdstr:set\n\
        op:1 fkey:a skey: opvalue:b\n\
      B 4294967041 1 0 0 72\n\
");
}

static std::string opToString(ReplOp op) {
  switch (op) {
    case ReplOp::REPL_OP_SET:
      return "set";
    case ReplOp::REPL_OP_DEL:
      return "del";
    case ReplOp::REPL_OP_STMT:
      return "stmt";
    case ReplOp::REPL_OP_SPEC:
      return "spec";
    case ReplOp::REPL_OP_DEL_RANGE:
      return "del_range";
    case ReplOp::REPL_OP_DEL_FILES_INCLUDE_END:
      return "del_files_include_end";
    case ReplOp::REPL_OP_DEL_FILES_EXCLUDE_END:
      return "del_files_exclude_end";
    default:
      std::cerr << "INVALID OP:" << static_cast<int>(op) << std::endl;
      assert(0);
      return "";
  }
}

void TScanCommand::printLog(const std::string& value) {
  auto eLogValue = ReplLogValueV2::decode(value);
  if (!eLogValue.ok()) {
    std::cerr << "ReplLogValueV2::decode failed!"
              << eLogValue.status().toString();
    return;
  }
  const auto& logValue = eLogValue.value();

  std::cout << "  txnid:" << logValue.getTxnId()
            << " slot:" << logValue.getChunkId()
            << " ts:" << logValue.getTimestamp() << " cmd:" << logValue.getCmd()
            << std::endl;

  if (logValue.getChunkId() == Transaction::CHUNKID_FLUSH) {
    std::cout << "    op:flush" << std::endl;
    return;
  } else if (logValue.getChunkId() == Transaction::CHUNKID_MIGRATE) {
    std::cout << "    op:migrate" << std::endl;
    return;
  }

  size_t offset = logValue.getHdrSize();
  auto data = logValue.getData();
  size_t dataSize = logValue.getDataSize();
  while (offset < dataSize) {
    size_t size = 0;
    auto eEntry = ReplLogValueEntryV2::decode(
      (const char*)data + offset, dataSize - offset, &size);
    if (!eEntry.ok()) {
      std::cerr << "ReplLogValueEntryV2::decode failed!"
                << eEntry.status().toString();
      return;
    }
    const auto& entry = eEntry.value();
    offset += size;

    auto eRecordKey = RecordKey::decode(entry.getOpKey());
    if (!eRecordKey.ok()) {
      std::cerr << "RecordKey::decode failed!"
                << eRecordKey.status().toString();
      return;
    }
    const auto& recordKey = eRecordKey.value();
    std::string pkey = recordKey.getChunkId() == TTLIndex::CHUNKID
      ? recordKey.getPrimaryKey().substr(13)
      : recordKey.getPrimaryKey();
    if (entry.getOp() == ReplOp::REPL_OP_DEL) {
      std::cout << "    op:" << opToString(entry.getOp()) << " pkey:" << pkey
                << " skey:" << recordKey.getSecondaryKey() << std::endl;
      continue;
    }
    auto eRecordValue = RecordValue::decode(entry.getOpValue());
    if (!eRecordValue.ok()) {
      std::cerr << "RecordValue::decode failed!"
                << eRecordValue.status().toString();
      return;
    }
    const auto& recordValue = eRecordValue.value();
    std::string opvalue =
      recordValue.getRecordType() == RecordType::RT_TTL_INDEX
      ? "ttl_index"
      : recordValue.getValue();
    std::cout << "    op:" << opToString(entry.getOp()) << " pkey:" << pkey
              << " skey:" << recordKey.getSecondaryKey()
              << " opvalue:" << opvalue << std::endl;
  }
}

std::string escapeNonPrintableAndNonAscii(const std::string& input) {
  std::ostringstream oss;
  for (const char c : input) {
    unsigned char uc = static_cast<unsigned char>(c);
    if (uc == '\a') {
      oss << "\\a";
    } else if (uc == '\b') {
      oss << "\\b";
    } else if (uc == '\t') {
      oss << "\\t";
    } else if (uc == '\n') {
      oss << "\\n";
    } else if (uc == '\r') {
      oss << "\\r";
    } else if (uc == '\\') {
      oss << "\\\\";
    } else if (uc >= 32 && uc <= 126) {
      oss << c;
    } else {
      oss << "\\x" << std::hex << std::setw(2) << std::setfill('0')
          << static_cast<int>(uc);
    }
  }
  return oss.str();
}

void TScanCommand::DoCommand() {
  if (!db_) {
    assert(GetExecuteState().IsFailed());
    return;
  }

  int num_keys_scanned = 0;
  ReadOptions scan_read_opts;
  scan_read_opts.total_order_seek = true;
  Iterator* it = db_->NewIterator(scan_read_opts, GetCfHandle());
  if (start_key_specified_) {
    it->Seek(start_key_);
  } else {
    it->SeekToFirst();
  }
  int ttl_start;
  if (!ParseIntOption(option_map_, ARG_TTL_START, ttl_start, exec_state_)) {
    ttl_start = DBWithTTLImpl::kMinTimestamp;  // TTL introduction time
  }
  int ttl_end;
  if (!ParseIntOption(option_map_, ARG_TTL_END, ttl_end, exec_state_)) {
    ttl_end = DBWithTTLImpl::kMaxTimestamp;  // Max time allowed by TTL feature
  }
  if (ttl_end < ttl_start) {
    fprintf(stderr, "Error: End time can't be less than start time\n");
    delete it;
    return;
  }
  if (is_db_ttl_ && timestamp_) {
    fprintf(stdout,
            "Scanning key-values from %s to %s\n",
            TimeToHumanString(ttl_start).c_str(),
            TimeToHumanString(ttl_end).c_str());
  }
  for (;
       it->Valid() && (!end_key_specified_ || it->key().ToString() < end_key_);
       it->Next()) {
    if (is_db_ttl_) {
      TtlIterator* it_ttl = static_cast_with_check<TtlIterator>(it);
      int rawtime = it_ttl->ttl_timestamp();
      if (rawtime < ttl_start || rawtime >= ttl_end) {
        continue;
      }
      if (timestamp_) {
        fprintf(stdout, "%s ", TimeToHumanString(rawtime).c_str());
      }
    }

    std::string formatted_key = it->key().ToString(false);
    std::string formatted_value = it->value().ToString(false);
    auto exptRcd = Record::decode(formatted_key, formatted_value);
    if (!exptRcd.ok()) {
      std::cerr << "record decode fail:" << exptRcd.status().toString();
      continue;
    }

    const auto& record = exptRcd.value();
    const auto& rk = record.getRecordKey();
    const auto& rv = record.getRecordValue();
    auto keyType = rk.getRecordType();
    /* NOTE(wayenchen) ignore if not primary key */
    if (keyType != RecordType::RT_DATA_META &&
        keyType != RecordType::RT_BINLOG) {
      continue;
    }
    uint64_t currentTs = msSinceEpoch();
    uint64_t targetTtl = rv.getTtl();
    if (targetTtl != 0 && currentTs >= targetTtl) {
      continue;
    }

    // value length of string
    uint64_t vallen = 0;
    // num of value of secondary key
    uint64_t fieldlen = 0;
    // record type
    char type = ' ';

    auto valueType = rv.getRecordType();
    if (valueType == RecordType::RT_KV) {
      vallen = rv.getValue().size();
      type = 'a';
    } else if (valueType == RecordType::RT_HASH_META) {
      Expected<HashMetaValue> eHashMeta = HashMetaValue::decode(rv.getValue());
      if (!eHashMeta.ok()) {
        std::cerr << "hash meta decode fail:" << eHashMeta.status().toString();
        continue;
      }
      fieldlen = eHashMeta.value().getCount();
      type = 'H';
    } else if (valueType == RecordType::RT_SET_META) {
      Expected<SetMetaValue> eSetMeta = SetMetaValue::decode(rv.getValue());
      if (!eSetMeta.ok()) {
        std::cerr << "set meta decode fail:" << eSetMeta.status().toString();
        continue;
      }
      fieldlen = eSetMeta.value().getCount();
      type = 'S';
    } else if (valueType == RecordType::RT_ZSET_META) {
      Expected<ZSlMetaValue> eZsetMeta = ZSlMetaValue::decode(rv.getValue());
      if (!eZsetMeta.ok()) {
        std::cerr << "zset meta decode fail:" << eZsetMeta.status().toString();
        continue;
      }
      /*NOTE(wayenchen) same value as zcard*/
      fieldlen = eZsetMeta.value().getCount() - 1;
      type = 'Z';
    } else if (valueType == RecordType::RT_LIST_META) {
      Expected<ListMetaValue> eListMeta = ListMetaValue::decode(rv.getValue());
      if (!eListMeta.ok()) {
        std::cerr << "list meta decode fail:" << eListMeta.status().toString();
        continue;
      }
      fieldlen = eListMeta.value().getTail() - eListMeta.value().getHead();
      type = 'L';
    } else if (keyType == RecordType::RT_BINLOG) {
      fieldlen = rv.encode().size();
      type = 'B';
    }

    auto pKey = rk.getPrimaryKey();
    if (keyType == RecordType::RT_BINLOG) {
      // binlog pk is binlogid and reversed bit
      auto pt = reinterpret_cast<uint64_t*>(const_cast<char*>(pKey.data()));
      pKey = std::to_string(htobe64(*pt));
    }

    auto hexKey = escapeNonPrintableAndNonAscii(pKey);

    // type dbid PrimaryKey ttl value(kv) subKeysCount(list/set/zset/hash)
    fprintf(stdout,
            "%c %" PRIu32 " %.*s %" PRIu64 " %" PRIu64 " %" PRIu64 "\n",
            type,
            rk.getDbId(),
            static_cast<int>(hexKey.size()),
            hexKey.data(),
            rv.getTtl(),
            vallen,
            fieldlen);
    if (keyType == RecordType::RT_BINLOG && print_log_) {
      printLog(formatted_value);
    }

    num_keys_scanned++;
    if (max_keys_scanned_ >= 0 && num_keys_scanned >= max_keys_scanned_) {
      break;
    }
  }
  if (!it->status().ok()) {  // Check for any errors found during the scan
    exec_state_ = LDBCommandExecuteResult::Failed(it->status().ToString());
  }
  delete it;
}

static const std::string ARG_SLOTS = "slots";
static const std::string ARG_MAX_DETAIL = "max_detail";

// Offline check for hash/list/set/zset torn by a migrated delete that was
// not shipped. Prints the key and the records that do not match. Does not
// delete anything.
class TCheckCommand : public LDBCommand {
 public:
  static std::string Name() {
    return "tcheck";
  }

  TCheckCommand(const std::vector<std::string>& params,
                const std::map<std::string, std::string>& options,
                const std::vector<std::string>& flags);

  void DoCommand() override;

  static void Help(std::string& ret);

 private:
  struct KeyId {
    uint32_t chunk = 0;
    uint32_t db = 0;
    std::string pk;

    bool operator<(const KeyId& o) const {
      if (chunk != o.chunk) {
        return chunk < o.chunk;
      }
      if (db != o.db) {
        return db < o.db;
      }
      return pk < o.pk;
    }
    bool operator==(const KeyId& o) const {
      return chunk == o.chunk && db == o.db && pk == o.pk;
    }
  };

  enum class Kind { HASH, SET, LIST, ZSET };

  struct MetaInfo {
    Kind kind = Kind::HASH;
    uint64_t count = 0;
    uint64_t head = 0;
    uint64_t tail = 0;
    uint64_t ttl = 0;
    bool eleSeen = false;
  };

  struct Group {
    bool active = false;
    RecordType type = RecordType::RT_INVALID;
    KeyId id;
    uint64_t n = 0;
    std::vector<std::string> samples;
    std::set<uint64_t> listIdx;
    std::vector<std::string> listBad;
    std::map<uint64_t, ZSlEleValue> zsetNodes;
  };

  static const char* kindName(Kind kind);
  bool slotOk(uint32_t chunk) const;
  void considerMeta(const RecordKey& rk, const RecordValue& rv);
  void flushGroup(Group& g);
  void addSample(std::vector<std::string>* samples, const std::string& s);
  void printHeader(const KeyId& id, Kind kind, const MetaInfo* meta);
  void checkCount(const KeyId& id,
                  Kind kind,
                  const std::vector<std::string>& samples,
                  uint64_t scanned);
  void checkList(const Group& g);
  void checkZset(const KeyId& id, const std::map<uint64_t, ZSlEleValue>& nodes);
  void reportUnseen();
  void scanPrefix(const KeyId& id,
                  RecordType type,
                  const std::function<void(const RecordKey&, const RecordValue&)>&
                    cb);

  std::set<uint32_t> slots_;
  size_t maxDetail_ = 32;
  std::map<KeyId, MetaInfo> metas_;
  uint64_t problemKeys_ = 0;
  bool headerPrinted_ = false;
  std::unique_ptr<Iterator> seekIt_;
};

TCheckCommand::TCheckCommand(const std::vector<std::string>& params,
                             const std::map<std::string, std::string>& options,
                             const std::vector<std::string>& flags)
  : LDBCommand(options,
               flags,
               true,
               BuildCmdLineOptions({ARG_SLOTS, ARG_MAX_DETAIL})) {
  auto itr = options.find(ARG_SLOTS);
  if (itr != options.end() && !itr->second.empty()) {
    std::stringstream ss(itr->second);
    std::string item;
    while (std::getline(ss, item, ',')) {
      if (item.empty()) {
        continue;
      }
      try {
        slots_.insert(static_cast<uint32_t>(std::stoul(item)));
      } catch (const std::exception&) {
        exec_state_ = LDBCommandExecuteResult::Failed("invalid --slots");
        return;
      }
    }
  }
  itr = options.find(ARG_MAX_DETAIL);
  if (itr != options.end()) {
    try {
      int n = std::stoi(itr->second);
      if (n < 0) {
        exec_state_ =
          LDBCommandExecuteResult::Failed("invalid --max_detail");
        return;
      }
      maxDetail_ = static_cast<size_t>(n);
    } catch (const std::exception&) {
      exec_state_ = LDBCommandExecuteResult::Failed("invalid --max_detail");
    }
  }
}

void TCheckCommand::Help(std::string& ret) {
  ret.append(
    "\
  tcheck\n\
          check hash/list/set/zset whose subkeys do not match the meta.\n\
          Prints the key and the mismatched records. Does not delete.\n\
    --slots=1,2,3\n\
          only these chunk ids. Default: all slots.\n\
    --max_detail=32\n\
          how many mismatched fields/members/indexes to print per key.\n\
  example:\n\
    ldb_tendis --db=data/db/0 --column_family=defaultcf tcheck --slots=6369\n\n");
}

const char* TCheckCommand::kindName(Kind kind) {
  switch (kind) {
    case Kind::HASH:
      return "HASH";
    case Kind::SET:
      return "SET";
    case Kind::LIST:
      return "LIST";
    case Kind::ZSET:
      return "ZSET";
  }
  return "?";
}

bool TCheckCommand::slotOk(uint32_t chunk) const {
  // User keys live in slots 0..16383. TTL index and other internal chunks
  // are not part of this check.
  if (chunk >= 16384) {
    return false;
  }
  if (slots_.empty()) {
    return true;
  }
  return slots_.count(chunk) != 0;
}

static std::string fmtScore(double score) {
  if (std::isfinite(score) && score == std::floor(score) &&
      std::fabs(score) < 1e15) {
    return std::to_string(static_cast<int64_t>(score));
  }
  char buf[64];
  snprintf(buf, sizeof(buf), "%.17g", score);
  return buf;
}

void TCheckCommand::addSample(std::vector<std::string>* samples,
                              const std::string& s) {
  if (samples->size() < maxDetail_) {
    samples->push_back(s);
  }
}

void TCheckCommand::printHeader(const KeyId& id,
                                Kind kind,
                                const MetaInfo* meta) {
  if (headerPrinted_) {
    return;
  }
  headerPrinted_ = true;
  problemKeys_++;
  auto key = escapeNonPrintableAndNonAscii(id.pk);
  fprintf(stdout,
          "%s slot=%" PRIu32 " db=%" PRIu32 " key=%s",
          kindName(kind),
          id.chunk,
          id.db,
          key.c_str());
  if (meta != nullptr) {
    fprintf(stdout, " ttl=%" PRIu64, meta->ttl);
    if (kind == Kind::LIST) {
      fprintf(stdout,
              " head=%" PRIu64 " tail=%" PRIu64 " meta_count=%" PRIu64,
              meta->head,
              meta->tail,
              meta->tail >= meta->head ? meta->tail - meta->head : 0);
    } else if (kind == Kind::ZSET) {
      uint64_t zcard = meta->count == 0 ? 0 : meta->count - 1;
      fprintf(stdout,
              " meta_count=%" PRIu64 " zcard=%" PRIu64,
              meta->count,
              zcard);
    } else {
      fprintf(stdout, " meta_count=%" PRIu64, meta->count);
    }
  } else {
    fprintf(stdout, " (no meta)");
  }
  fprintf(stdout, "\n");
}

void TCheckCommand::considerMeta(const RecordKey& rk, const RecordValue& rv) {
  MetaInfo meta;
  meta.ttl = rv.getTtl();
  auto valueType = rv.getRecordType();
  if (valueType == RecordType::RT_HASH_META) {
    auto decoded = HashMetaValue::decode(rv.getValue());
    if (!decoded.ok()) {
      return;
    }
    meta.kind = Kind::HASH;
    meta.count = decoded.value().getCount();
  } else if (valueType == RecordType::RT_SET_META) {
    auto decoded = SetMetaValue::decode(rv.getValue());
    if (!decoded.ok()) {
      return;
    }
    meta.kind = Kind::SET;
    meta.count = decoded.value().getCount();
  } else if (valueType == RecordType::RT_LIST_META) {
    auto decoded = ListMetaValue::decode(rv.getValue());
    if (!decoded.ok()) {
      return;
    }
    meta.kind = Kind::LIST;
    meta.head = decoded.value().getHead();
    meta.tail = decoded.value().getTail();
    meta.count = meta.tail >= meta.head ? meta.tail - meta.head : 0;
  } else if (valueType == RecordType::RT_ZSET_META) {
    auto decoded = ZSlMetaValue::decode(rv.getValue());
    if (!decoded.ok()) {
      return;
    }
    meta.kind = Kind::ZSET;
    meta.count = decoded.value().getCount();
  } else {
    return;
  }
  KeyId id{rk.getChunkId(), rk.getDbId(), rk.getPrimaryKey()};
  metas_[id] = meta;
}

void TCheckCommand::checkCount(const KeyId& id,
                               Kind kind,
                               const std::vector<std::string>& samples,
                               uint64_t scanned) {
  auto it = metas_.find(id);
  headerPrinted_ = false;
  if (it == metas_.end()) {
    printHeader(id, kind, nullptr);
    fprintf(stdout, "  scanned=%" PRIu64 "\n", scanned);
    for (const auto& s : samples) {
      fprintf(stdout, "  %s\n", s.c_str());
    }
    if (scanned > samples.size()) {
      fprintf(stdout,
              "  ... %" PRIu64 " more\n",
              scanned - static_cast<uint64_t>(samples.size()));
    }
    return;
  }
  it->second.eleSeen = true;
  if (it->second.count == scanned) {
    return;
  }
  printHeader(id, kind, &it->second);
  fprintf(stdout, "  scanned=%" PRIu64 "\n", scanned);
  for (const auto& s : samples) {
    fprintf(stdout, "  %s\n", s.c_str());
  }
  if (scanned > samples.size()) {
    fprintf(stdout,
            "  ... %" PRIu64 " more\n",
            scanned - static_cast<uint64_t>(samples.size()));
  }
}

void TCheckCommand::checkList(const Group& g) {
  auto it = metas_.find(g.id);
  headerPrinted_ = false;
  if (it == metas_.end()) {
    printHeader(g.id, Kind::LIST, nullptr);
    fprintf(stdout, "  scanned=%" PRIu64 "\n", g.n);
    for (const auto& s : g.samples) {
      fprintf(stdout, "  %s\n", s.c_str());
    }
    return;
  }
  auto& meta = it->second;
  meta.eleSeen = true;
  std::vector<std::string> problems;
  if (meta.tail < meta.head) {
    problems.push_back("tail < head");
  }
  uint64_t expect = meta.tail >= meta.head ? meta.tail - meta.head : 0;
  if (expect != g.n) {
    problems.push_back("meta_count " + std::to_string(expect) + " scanned " +
                       std::to_string(g.n));
  }
  if (meta.tail >= meta.head) {
    uint64_t shown = 0;
    for (uint64_t idx = meta.head; idx < meta.tail; ++idx) {
      if (g.listIdx.count(idx) != 0) {
        continue;
      }
      if (shown < maxDetail_) {
        problems.push_back("missing index " + std::to_string(idx));
        shown++;
      }
    }
  }
  for (uint64_t idx : g.listIdx) {
    if (problems.size() >= maxDetail_) {
      break;
    }
    if (meta.tail < meta.head || idx < meta.head || idx >= meta.tail) {
      problems.push_back("index " + std::to_string(idx) + " outside [head, tail)");
    }
  }
  for (const auto& bad : g.listBad) {
    if (problems.size() >= maxDetail_) {
      break;
    }
    problems.push_back(bad);
  }
  if (problems.empty()) {
    return;
  }
  printHeader(g.id, Kind::LIST, &meta);
  for (const auto& line : problems) {
    fprintf(stdout, "  %s\n", line.c_str());
  }
}

void TCheckCommand::scanPrefix(
  const KeyId& id,
  RecordType type,
  const std::function<void(const RecordKey&, const RecordValue&)>& cb) {
  RecordKey start(id.chunk, id.db, type, id.pk, "", 0);
  RecordKey end(id.chunk, id.db, type, id.pk, "", UINT64_MAX);
  std::string endKey = end.prefixPk();
  seekIt_->Seek(start.prefixPk());
  for (; seekIt_->Valid() && seekIt_->key().ToString() < endKey;
       seekIt_->Next()) {
    auto rec = Record::decode(seekIt_->key().ToString(),
                              seekIt_->value().ToString());
    if (!rec.ok()) {
      continue;
    }
    cb(rec.value().getRecordKey(), rec.value().getRecordValue());
  }
}

void TCheckCommand::checkZset(const KeyId& id,
                              const std::map<uint64_t, ZSlEleValue>& nodes) {
  auto it = metas_.find(id);
  headerPrinted_ = false;
  if (it == metas_.end() || it->second.kind != Kind::ZSET) {
    printHeader(id, Kind::ZSET, nullptr);
    fprintf(stdout, "  skiplist_nodes=%zu\n", nodes.size());
    size_t shown = 0;
    for (const auto& kv : nodes) {
      if (shown >= maxDetail_) {
        break;
      }
      if (kv.second.getSubKey().empty() && kv.first == ZSlMetaValue::HEAD_ID) {
        continue;
      }
      fprintf(stdout,
              "  skiplist pos=%" PRIu64 " score=%s subkey=%s\n",
              kv.first,
              fmtScore(kv.second.getScore()).c_str(),
              escapeNonPrintableAndNonAscii(kv.second.getSubKey()).c_str());
      shown++;
    }
    return;
  }
  auto& meta = it->second;
  meta.eleSeen = true;

  std::map<std::string, double> hashMembers;
  std::vector<std::string> hashDecodeFail;
  scanPrefix(id, RecordType::RT_ZSET_H_ELE, [&](const RecordKey& rk,
                                                const RecordValue& rv) {
    auto score = doubleDecode(rv.getValue());
    if (!score.ok()) {
      if (hashDecodeFail.size() < maxDetail_) {
        hashDecodeFail.push_back(escapeNonPrintableAndNonAscii(rk.getSecondaryKey()));
      }
      return;
    }
    hashMembers[rk.getSecondaryKey()] = score.value();
  });

  std::vector<uint64_t> linked;
  std::set<uint64_t> linkedSet;
  std::vector<std::string> problems;
  auto head = nodes.find(ZSlMetaValue::HEAD_ID);
  if (head == nodes.end()) {
    problems.push_back("skiplist head missing");
  } else {
    uint64_t pos = head->second.getForward(1);
    size_t guard = nodes.size() + 1;
    while (pos != 0 && guard-- > 0) {
      auto node = nodes.find(pos);
      if (node == nodes.end()) {
        problems.push_back("skiplist forward missing pos " + std::to_string(pos));
        break;
      }
      if (!linkedSet.insert(pos).second) {
        problems.push_back("skiplist cycle at pos " + std::to_string(pos));
        break;
      }
      linked.push_back(pos);
      pos = node->second.getForward(1);
    }
  }

  uint64_t zcard = meta.count == 0 ? 0 : meta.count - 1;
  if (zcard != linked.size()) {
    problems.push_back("zcard " + std::to_string(zcard) + " linked " +
                       std::to_string(linked.size()));
  }
  if (hashMembers.size() != linked.size()) {
    problems.push_back("hash_members " + std::to_string(hashMembers.size()) +
                       " linked " + std::to_string(linked.size()));
  }

  std::set<std::string> linkedMembers;
  for (uint64_t pos : linked) {
    const auto& node = nodes.at(pos);
    linkedMembers.insert(node.getSubKey());
    auto hash = hashMembers.find(node.getSubKey());
    if (hash == hashMembers.end()) {
      if (problems.size() < maxDetail_) {
        problems.push_back(
          "skiplist pos " + std::to_string(pos) + " score " +
          fmtScore(node.getScore()) + " subkey " +
          escapeNonPrintableAndNonAscii(node.getSubKey()) + " has no hash");
      }
    } else if (hash->second != node.getScore()) {
      if (problems.size() < maxDetail_) {
        problems.push_back(
          "score mismatch subkey " +
          escapeNonPrintableAndNonAscii(node.getSubKey()) + " skiplist " +
          fmtScore(node.getScore()) + " hash " + fmtScore(hash->second));
      }
    }
  }
  for (const auto& hv : hashMembers) {
    if (problems.size() >= maxDetail_) {
      break;
    }
    if (linkedMembers.count(hv.first) != 0) {
      continue;
    }
    problems.push_back("hash member " + escapeNonPrintableAndNonAscii(hv.first) +
                       " score " + fmtScore(hv.second) + " not in skiplist");
  }
  for (const auto& kv : nodes) {
    if (problems.size() >= maxDetail_) {
      break;
    }
    if (kv.first == ZSlMetaValue::HEAD_ID || linkedSet.count(kv.first) != 0) {
      continue;
    }
    problems.push_back(
      "skiplist pos " + std::to_string(kv.first) + " score " +
      fmtScore(kv.second.getScore()) + " subkey " +
      escapeNonPrintableAndNonAscii(kv.second.getSubKey()) +
      " not reached from head");
  }
  for (const auto& bad : hashDecodeFail) {
    if (problems.size() >= maxDetail_) {
      break;
    }
    problems.push_back("hash decode failed member " + bad);
  }
  if (problems.empty()) {
    return;
  }
  printHeader(id, Kind::ZSET, &meta);
  for (const auto& line : problems) {
    fprintf(stdout, "  %s\n", line.c_str());
  }
}

void TCheckCommand::flushGroup(Group& g) {
  if (!g.active) {
    return;
  }
  if (g.type == RecordType::RT_HASH_ELE) {
    checkCount(g.id, Kind::HASH, g.samples, g.n);
  } else if (g.type == RecordType::RT_SET_ELE) {
    checkCount(g.id, Kind::SET, g.samples, g.n);
  } else if (g.type == RecordType::RT_LIST_ELE) {
    checkList(g);
  } else if (g.type == RecordType::RT_ZSET_H_ELE) {
    auto it = metas_.find(g.id);
    if (it == metas_.end() || it->second.kind != Kind::ZSET) {
      headerPrinted_ = false;
      printHeader(g.id, Kind::ZSET, nullptr);
      fprintf(stdout, "  hash_members=%" PRIu64 "\n", g.n);
      for (const auto& s : g.samples) {
        fprintf(stdout, "  %s\n", s.c_str());
      }
    }
  } else if (g.type == RecordType::RT_ZSET_S_ELE) {
    checkZset(g.id, g.zsetNodes);
  }
  g = Group();
}

void TCheckCommand::reportUnseen() {
  for (auto& kv : metas_) {
    if (kv.second.eleSeen) {
      continue;
    }
    if (kv.second.kind != Kind::ZSET && kv.second.count == 0) {
      continue;
    }
    headerPrinted_ = false;
    if (kv.second.kind == Kind::ZSET) {
      std::map<uint64_t, ZSlEleValue> nodes;
      scanPrefix(kv.first, RecordType::RT_ZSET_S_ELE, [&](const RecordKey& rk,
                                                          const RecordValue& rv) {
        uint64_t pos = 0;
        try {
          pos = std::stoull(rk.getSecondaryKey());
        } catch (const std::exception&) {
          return;
        }
        auto node = ZSlEleValue::decode(rv.getValue());
        if (node.ok()) {
          nodes[pos] = std::move(node.value());
        }
      });
      checkZset(kv.first, nodes);
      continue;
    }
    printHeader(kv.first, kv.second.kind, &kv.second);
    fprintf(stdout, "  scanned=0\n");
  }
}

void TCheckCommand::DoCommand() {
  if (!db_) {
    assert(GetExecuteState().IsFailed());
    return;
  }
  ReadOptions scanOpts;
  scanOpts.total_order_seek = true;
  std::unique_ptr<Iterator> it(db_->NewIterator(scanOpts, GetCfHandle()));
  seekIt_.reset(db_->NewIterator(scanOpts, GetCfHandle()));

  Group group;
  // Key order starts with the chunk id. With --slots, seek to each slot
  // instead of walking every other slot's records.
  auto scan = [&](Iterator* iter, const std::string* endKey) {
    Slice endSlice;
    if (endKey != nullptr) {
      endSlice = Slice(*endKey);
    }
    for (; iter->Valid(); iter->Next()) {
      if (endKey != nullptr && iter->key().compare(endSlice) >= 0) {
        break;
      }
      auto rec = Record::decode(iter->key().ToString(), iter->value().ToString());
      if (!rec.ok()) {
        continue;
      }
      const auto& rk = rec.value().getRecordKey();
      const auto& rv = rec.value().getRecordValue();
      if (!slotOk(rk.getChunkId())) {
        continue;
      }
      auto keyType = rk.getRecordType();
      if (keyType == RecordType::RT_DATA_META) {
        considerMeta(rk, rv);
        continue;
      }
      if (keyType != RecordType::RT_HASH_ELE &&
          keyType != RecordType::RT_SET_ELE &&
          keyType != RecordType::RT_LIST_ELE &&
          keyType != RecordType::RT_ZSET_H_ELE &&
          keyType != RecordType::RT_ZSET_S_ELE) {
        continue;
      }
      KeyId id{rk.getChunkId(), rk.getDbId(), rk.getPrimaryKey()};
      if (!group.active || group.type != keyType || !(group.id == id)) {
        flushGroup(group);
        group.active = true;
        group.type = keyType;
        group.id = id;
      }
      group.n++;
      if (keyType == RecordType::RT_HASH_ELE ||
          keyType == RecordType::RT_SET_ELE) {
        addSample(&group.samples,
                  escapeNonPrintableAndNonAscii(rk.getSecondaryKey()));
      } else if (keyType == RecordType::RT_LIST_ELE) {
        try {
          group.listIdx.insert(std::stoull(rk.getSecondaryKey()));
          if (group.samples.size() < maxDetail_) {
            addSample(&group.samples, "index " + rk.getSecondaryKey());
          }
        } catch (const std::exception&) {
          if (group.listBad.size() < maxDetail_) {
            group.listBad.push_back(
              "bad index " +
              escapeNonPrintableAndNonAscii(rk.getSecondaryKey()));
          }
        }
      } else if (keyType == RecordType::RT_ZSET_H_ELE) {
        auto score = doubleDecode(rv.getValue());
        std::string line =
          "hash member " + escapeNonPrintableAndNonAscii(rk.getSecondaryKey());
        if (score.ok()) {
          line += " score " + fmtScore(score.value());
        }
        addSample(&group.samples, line);
      } else if (keyType == RecordType::RT_ZSET_S_ELE) {
        try {
          uint64_t pos = std::stoull(rk.getSecondaryKey());
          auto node = ZSlEleValue::decode(rv.getValue());
          if (node.ok()) {
            group.zsetNodes[pos] = std::move(node.value());
          }
        } catch (const std::exception&) {
        }
      }
    }
  };

  if (slots_.empty()) {
    it->SeekToFirst();
    scan(it.get(), nullptr);
  } else {
    for (uint32_t slot : slots_) {
      std::string start =
        RecordKey(slot, 0, RecordType::RT_INVALID, "", "").prefixChunkid();
      std::string end =
        RecordKey(slot + 1, 0, RecordType::RT_INVALID, "", "").prefixChunkid();
      it->Seek(start);
      scan(it.get(), &end);
      flushGroup(group);
    }
  }
  flushGroup(group);
  reportUnseen();
  if (!it->status().ok()) {
    exec_state_ = LDBCommandExecuteResult::Failed(it->status().ToString());
  }
  // Run() deletes the DB before this object is destroyed. Drop iterators
  // first, or their destructor locks a mutex the DB already destroyed.
  it.reset();
  seekIt_.reset();
  fprintf(stderr,
          "tcheck metas=%zu problem_keys=%" PRIu64 "\n",
          metas_.size(),
          problemKeys_);
}

static void PrintHelp(const LDBOptions& ldb_options,
                      const char* /*exec_name*/,
                      bool to_stderr) {
  std::string ret;
  ret.append("ldb_tendis - Tendisplus Tool");
  ret.append("\n\n");
  TScanCommand::Help(ret);
  TCheckCommand::Help(ret);
  fprintf(to_stderr ? stderr : stdout, "%s\n", ret.c_str());
}

int main(int argc, char** argv) {
  const LDBOptions& ldb_options = LDBOptions();
  if (argc <= 2) {
    if (argc <= 1) {
      PrintHelp(ldb_options, argv[0], /*to_stderr*/ true);
      return 1;
    } else if (std::string(argv[1]) == "--version") {
      printf("ldb_tendis from RocksDB %d.%d.%d\n",
             ROCKSDB_MAJOR,
             ROCKSDB_MINOR,
             ROCKSDB_PATCH);
      return 0;
    } else if (std::string(argv[1]) == "--help") {
      PrintHelp(ldb_options, argv[0], /*to_stderr*/ false);
      return 0;
    } else {
      PrintHelp(ldb_options, argv[0], /*to_stderr*/ true);
      return 1;
    }
  }

  Options options = Options();
  const std::vector<ColumnFamilyDescriptor>* column_families = nullptr;
  std::vector<std::string> args;
  for (int i = 1; i < argc; i++) {
    args.push_back(argv[i]);
  }
  auto selectFunc = [&](const LDBCommand::ParsedParams& parsed_params) {
    if (parsed_params.cmd == TScanCommand::Name()) {
      return static_cast<LDBCommand*>(
        new TScanCommand(parsed_params.cmd_params,
                         parsed_params.option_map,
                         parsed_params.flags));
    }
    if (parsed_params.cmd == TCheckCommand::Name()) {
      return static_cast<LDBCommand*>(
        new TCheckCommand(parsed_params.cmd_params,
                          parsed_params.option_map,
                          parsed_params.flags));
    }
    return static_cast<LDBCommand*>(nullptr);
  };
  LDBCommand* cmdObj = LDBCommand::InitFromCmdLineArgs(
    args, options, ldb_options, column_families, selectFunc);
  if (cmdObj == nullptr) {
    fprintf(stderr, "Unknown command\n");
    PrintHelp(ldb_options, argv[0], /*to_stderr*/ true);
    return 1;
  }

  if (!cmdObj->ValidateCmdLineOptions()) {
    return 1;
  }

  cmdObj->Run();
  LDBCommandExecuteResult ret = cmdObj->GetExecuteState();
  if (!ret.ToString().empty()) {
    fprintf(stderr, "%s\n", ret.ToString().c_str());
  }
  delete cmdObj;

  return ret.IsFailed() ? 1 : 0;
}
