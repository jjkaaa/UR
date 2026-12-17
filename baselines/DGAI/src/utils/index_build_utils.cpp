#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <vector>
#include <cblas.h>
#include <chrono>
#include <cblas.h>

#include "utils/index_build_utils.h"
#include "utils/cached_io.h"
#include "index.h"
#include "omp.h"
#include "utils/partition.h"
#include "utils.h"

namespace pipeann {
  template<typename T>
  void normalize_data_file(const std::string &inFileName, const std::string &outFileName) {
    std::ifstream readr(inFileName, std::ios::binary);
    std::ofstream writr(outFileName, std::ios::binary);

    int npts_s32, ndims_s32;
    readr.read((char *) &npts_s32, sizeof(int32_t));
    readr.read((char *) &ndims_s32, sizeof(int32_t));

    writr.write((char *) &npts_s32, sizeof(int32_t));
    writr.write((char *) &ndims_s32, sizeof(int32_t));

    uint64_t npts = (uint64_t) npts_s32, ndims = (uint64_t) ndims_s32;
    LOG(INFO) << "Normalizing vectors in file: " << inFileName;
    LOG(INFO) << "Dataset: #pts = " << npts << ", # dims = " << ndims;

    uint64_t blk_size = 131072;
    uint64_t nblks = ROUND_UP(npts, blk_size) / blk_size;
    LOG(INFO) << "# blks: " << nblks;

    T *read_buf = new T[blk_size * ndims];
    for (uint64_t i = 0; i < nblks; i++) {
      uint64_t cblk_size = std::min(npts - i * blk_size, blk_size);
      readr.read((char *) read_buf, cblk_size * ndims * sizeof(T));
#pragma omp parallel for schedule(static, 4096)
      for (uint64_t j = 0; j < cblk_size; j++) {
        normalize_data(read_buf + j * ndims, read_buf + j * ndims, ndims);
      }
      writr.write((char *) read_buf, cblk_size * ndims * sizeof(T));
    }
    delete[] read_buf;

    LOG(INFO) << "Wrote normalized points to file: " << outFileName;
  }

  /***************************************************
      Support for Merging Many Vamana Indices
   ***************************************************/

  void read_idmap(const std::string &fname, std::vector<unsigned> &ivecs) {
    uint32_t npts32, dim;
    size_t actual_file_size = get_file_size(fname);
    std::ifstream reader(fname.c_str(), std::ios::binary);
    reader.read((char *) &npts32, sizeof(uint32_t));
    reader.read((char *) &dim, sizeof(uint32_t));
    if (dim != 1 || actual_file_size != ((size_t) npts32) * sizeof(uint32_t) + 2 * sizeof(uint32_t)) {
      LOG(ERROR) << "Error reading idmap file. Check if the file is bin file with 1 dimensional data. Actual: "
                 << actual_file_size << ", expected: " << (size_t) npts32 + 2 * sizeof(uint32_t);

      crash();
    }
    ivecs.resize(npts32);
    reader.read((char *) ivecs.data(), ((size_t) npts32) * sizeof(uint32_t));
    reader.close();
  }

  int merge_shards(const std::string &vamana_prefix, const std::string &vamana_suffix, const std::string &idmaps_prefix,
                   const std::string &idmaps_suffix, const uint64_t nshards, unsigned max_degree,
                   const std::string &output_vamana, const std::string &medoids_file) {
    // Read ID maps
    std::vector<std::string> vamana_names(nshards);
    std::vector<std::vector<unsigned>> idmaps(nshards);
    for (uint64_t shard = 0; shard < nshards; shard++) {
      vamana_names[shard] = vamana_prefix + std::to_string(shard) + vamana_suffix;
      read_idmap(idmaps_prefix + std::to_string(shard) + idmaps_suffix, idmaps[shard]);
    }

    // find max node id
    uint64_t nnodes = 0;
    uint64_t nelems = 0;
    for (auto &idmap : idmaps) {
      for (auto &id : idmap) {
        nnodes = std::max(nnodes, (uint64_t) id);
      }
      nelems += idmap.size();
    }
    nnodes++;
    LOG(INFO) << "# nodes: " << nnodes << ", max. degree: " << max_degree;

    // compute inverse map: node -> shards
    std::vector<std::pair<unsigned, unsigned>> node_shard;
    node_shard.reserve(nelems);
    for (uint64_t shard = 0; shard < nshards; shard++) {
      LOG(INFO) << "Creating inverse map -- shard #" << shard;
      for (uint64_t idx = 0; idx < idmaps[shard].size(); idx++) {
        uint64_t node_id = idmaps[shard][idx];
        node_shard.push_back(std::make_pair((uint32_t) node_id, (uint32_t) shard));
      }
    }
    std::sort(node_shard.begin(), node_shard.end(), [](const auto &left, const auto &right) {
      return left.first < right.first || (left.first == right.first && left.second < right.second);
    });
    LOG(INFO) << "Finished computing node -> shards map";

    // create cached vamana readers
    std::vector<cached_ifstream> vamana_readers(nshards);
    for (uint64_t i = 0; i < nshards; i++) {
      vamana_readers[i].open(vamana_names[i], 1024 * 1048576);
      size_t expected_file_size;
      vamana_readers[i].read((char *) &expected_file_size, sizeof(uint64_t));
    }

    size_t merged_index_size = 24;
    size_t merged_index_frozen = 0;
    // create cached vamana writers
    cached_ofstream diskann_writer(output_vamana, 1024 * 1048576);
    diskann_writer.write((char *) &merged_index_size, sizeof(uint64_t));

    unsigned output_width = max_degree;
    unsigned max_input_width = 0;
    // read width from each vamana to advance buffer by sizeof(unsigned) bytes
    for (auto &reader : vamana_readers) {
      unsigned input_width;
      reader.read((char *) &input_width, sizeof(unsigned));
      max_input_width = input_width > max_input_width ? input_width : max_input_width;
    }

    LOG(INFO) << "Max input width: " << max_input_width << ", output width: " << output_width;

    diskann_writer.write((char *) &output_width, sizeof(unsigned));
    std::ofstream medoid_writer(medoids_file.c_str(), std::ios::binary);
    uint32_t nshards_u32 = (uint32_t) nshards;
    uint32_t one_val = 1;
    medoid_writer.write((char *) &nshards_u32, sizeof(uint32_t));
    medoid_writer.write((char *) &one_val, sizeof(uint32_t));

    uint64_t vamana_index_frozen = 0;
    for (uint64_t shard = 0; shard < nshards; shard++) {
      unsigned medoid;
      // read medoid
      vamana_readers[shard].read((char *) &medoid, sizeof(unsigned));
      vamana_readers[shard].read((char *) &vamana_index_frozen, sizeof(uint64_t));
      assert(vamana_index_frozen == false);
      // rename medoid
      medoid = idmaps[shard][medoid];

      medoid_writer.write((char *) &medoid, sizeof(uint32_t));
      // write renamed medoid
      if (shard == (nshards - 1))  //--> uncomment if running hierarchical
        diskann_writer.write((char *) &medoid, sizeof(unsigned));
    }
    diskann_writer.write((char *) &merged_index_frozen, sizeof(uint64_t));
    medoid_writer.close();

    LOG(INFO) << "Starting merge";

    // random_shuffle() is deprecated.
    std::random_device rng;
    std::mt19937 urng(rng());

    std::vector<bool> nhood_set(nnodes, 0);
    std::vector<unsigned> final_nhood;

    unsigned nnbrs = 0, shard_nnbrs = 0;
    unsigned cur_id = 0;
    for (const auto &id_shard : node_shard) {
      unsigned node_id = id_shard.first;
      unsigned shard_id = id_shard.second;
      if (cur_id < node_id) {
        // random_shuffle() is deprecated.
        std::shuffle(final_nhood.begin(), final_nhood.end(), urng);
        nnbrs = (unsigned) std::min(final_nhood.size(), (uint64_t) max_degree);
        // write into merged ofstream
        diskann_writer.write((char *) &nnbrs, sizeof(unsigned));
        diskann_writer.write((char *) final_nhood.data(), nnbrs * sizeof(unsigned));
        merged_index_size += (sizeof(unsigned) + nnbrs * sizeof(unsigned));
        if (cur_id % 499999 == 1) {
          LOG(INFO) << cur_id << "...";
        }
        cur_id = node_id;
        nnbrs = 0;
        for (auto &p : final_nhood)
          nhood_set[p] = 0;
        final_nhood.clear();
      }
      // read from shard_id ifstream
      vamana_readers[shard_id].read((char *) &shard_nnbrs, sizeof(unsigned));
      std::vector<unsigned> shard_nhood(shard_nnbrs);
      vamana_readers[shard_id].read((char *) shard_nhood.data(), shard_nnbrs * sizeof(unsigned));

      // rename nodes
      for (uint64_t j = 0; j < shard_nnbrs; j++) {
        if (nhood_set[idmaps[shard_id][shard_nhood[j]]] == 0) {
          nhood_set[idmaps[shard_id][shard_nhood[j]]] = 1;
          final_nhood.emplace_back(idmaps[shard_id][shard_nhood[j]]);
        }
      }
    }

    // random_shuffle() is deprecated.
    std::shuffle(final_nhood.begin(), final_nhood.end(), urng);
    nnbrs = (unsigned) std::min(final_nhood.size(), (uint64_t) max_degree);
    // write into merged ofstream
    diskann_writer.write((char *) &nnbrs, sizeof(unsigned));
    diskann_writer.write((char *) final_nhood.data(), nnbrs * sizeof(unsigned));
    merged_index_size += (sizeof(unsigned) + nnbrs * sizeof(unsigned));
    for (auto &p : final_nhood)
      nhood_set[p] = 0;
    final_nhood.clear();

    LOG(INFO) << "Expected size: " << merged_index_size;

    diskann_writer.reset();
    diskann_writer.write((char *) &merged_index_size, sizeof(uint64_t));

    LOG(INFO) << "Finished merge";
    return 0;
  }

  // Build the DGAI reorder map for the *merged global ID space*.  A local
  // partition file contains local shard IDs, while the merged Vamana file
  // contains original input IDs.  Since every source point is replicated into
  // k_base shards, translate through each shard's IDs file, deduplicate global
  // IDs, and repack the surviving order using the final global R capacity.
  static int save_merged_reorder_partition(const std::string &output_prefix,
                                           const std::string &merged_index_prefix,
                                           uint64_t nshards, unsigned global_R,
                                           uint64_t global_n) {
    const size_t local_R = 2 * global_R / 3;
    const uint64_t expected_local_C = SECTOR_LEN / ((local_R + 1) * sizeof(uint32_t));
    const uint64_t global_C = SECTOR_LEN / ((global_R + 1) * sizeof(uint32_t));
    if (global_C == 0 || expected_local_C == 0 || global_n > UINT32_MAX) {
      LOG(ERROR) << "Invalid reorder-map dimensions: R=" << global_R << " N=" << global_n;
      return -1;
    }

    std::vector<uint8_t> global_seen(global_n, 0);
    std::vector<uint32_t> global_order;
    global_order.reserve(global_n);
    uint64_t membership_count = 0, duplicate_global_ids = 0;

    for (uint64_t shard = 0; shard < nshards; ++shard) {
      const std::string shard_base = merged_index_prefix + "_subshard-" + std::to_string(shard);
      const std::string idmap_path = shard_base + "_ids_uint32.bin";
      const std::string partition_path = shard_base + "_partition.bin.dgai";
      std::vector<unsigned> local_to_global;
      read_idmap(idmap_path, local_to_global);

      std::ifstream in(partition_path, std::ios::binary);
      if (!in) {
        LOG(ERROR) << "Missing local reorder map: " << partition_path;
        return -1;
      }
      uint64_t local_C = 0, partition_count = 0, local_n = 0;
      in.read(reinterpret_cast<char *>(&local_C), sizeof(local_C));
      in.read(reinterpret_cast<char *>(&partition_count), sizeof(partition_count));
      in.read(reinterpret_cast<char *>(&local_n), sizeof(local_n));
      if (!in || local_C != expected_local_C || local_n != local_to_global.size() || partition_count == 0) {
        LOG(ERROR) << "Local reorder-map header mismatch for shard " << shard
                   << ": C=" << local_C << " expected_C=" << expected_local_C
                   << " partitions=" << partition_count << " n=" << local_n
                   << " ids=" << local_to_global.size();
        return -1;
      }
      const uint64_t expected_bytes = 3 * sizeof(uint64_t) +
          partition_count * (sizeof(uint32_t) + local_C * sizeof(uint32_t));
      in.seekg(0, std::ios::end);
      const auto actual_bytes = in.tellg();
      if (actual_bytes < 0 || static_cast<uint64_t>(actual_bytes) != expected_bytes) {
        LOG(ERROR) << "Local reorder-map extent mismatch for shard " << shard
                   << ": got=" << actual_bytes << " expected=" << expected_bytes;
        return -1;
      }
      in.seekg(3 * sizeof(uint64_t), std::ios::beg);

      std::vector<uint8_t> local_seen(local_n, 0);
      std::vector<uint32_t> slots(local_C);
      uint64_t local_count = 0;
      for (uint64_t page = 0; page < partition_count; ++page) {
        uint32_t count = 0;
        in.read(reinterpret_cast<char *>(&count), sizeof(count));
        in.read(reinterpret_cast<char *>(slots.data()), slots.size() * sizeof(uint32_t));
        if (!in || count == 0 || count > local_C) {
          LOG(ERROR) << "Invalid local page count in shard " << shard << " page " << page;
          return -1;
        }
        for (uint64_t slot = 0; slot < local_C; ++slot) {
          const uint32_t local_id = slots[slot];
          if (slot >= count) {
            if (local_id != kInvalidID) {
              LOG(ERROR) << "Non-empty local padding slot in shard " << shard << " page " << page;
              return -1;
            }
            continue;
          }
          if (local_id >= local_n || local_seen[local_id]) {
            LOG(ERROR) << "Invalid/duplicate local ID in shard " << shard << ": " << local_id;
            return -1;
          }
          local_seen[local_id] = 1;
          ++local_count;
          ++membership_count;
          const uint32_t global_id = local_to_global[local_id];
          if (global_id >= global_n) {
            LOG(ERROR) << "Shard ID map contains out-of-range global ID " << global_id;
            return -1;
          }
          if (global_seen[global_id]) {
            ++duplicate_global_ids;
          } else {
            global_seen[global_id] = 1;
            global_order.push_back(global_id);
          }
        }
      }
      if (local_count != local_n ||
          std::find(local_seen.begin(), local_seen.end(), uint8_t(0)) != local_seen.end()) {
        LOG(ERROR) << "Local reorder map does not cover every point in shard " << shard
                   << ": mapped=" << local_count << " expected=" << local_n;
        return -1;
      }
    }

    if (global_order.size() != global_n ||
        std::find(global_seen.begin(), global_seen.end(), uint8_t(0)) != global_seen.end() ||
        duplicate_global_ids != membership_count - global_n) {
      LOG(ERROR) << "Merged reorder-map coverage mismatch: unique=" << global_order.size()
                 << " expected=" << global_n << " memberships=" << membership_count
                 << " duplicates=" << duplicate_global_ids;
      return -1;
    }

    const std::string output_path = output_prefix + "_partition.bin.dgai";
    const std::string temp_path = output_path + ".tmp";
    if (file_exists(output_path) || file_exists(temp_path)) {
      LOG(ERROR) << "Refusing to replace existing merged reorder map: " << output_path;
      return -1;
    }
    const uint64_t global_partitions = (global_n + global_C - 1) / global_C;
    std::ofstream out(temp_path, std::ios::binary | std::ios::out);
    if (!out) {
      LOG(ERROR) << "Cannot create merged reorder map: " << temp_path;
      return -1;
    }
    out.write(reinterpret_cast<const char *>(&global_C), sizeof(global_C));
    out.write(reinterpret_cast<const char *>(&global_partitions), sizeof(global_partitions));
    out.write(reinterpret_cast<const char *>(&global_n), sizeof(global_n));
    std::vector<uint32_t> global_slots(global_C, kInvalidID);
    uint64_t cursor = 0;
    for (uint64_t page = 0; page < global_partitions; ++page) {
      std::fill(global_slots.begin(), global_slots.end(), kInvalidID);
      const uint32_t count = static_cast<uint32_t>(std::min<uint64_t>(global_C, global_n - cursor));
      for (uint32_t slot = 0; slot < count; ++slot) global_slots[slot] = global_order[cursor++];
      out.write(reinterpret_cast<const char *>(&count), sizeof(count));
      out.write(reinterpret_cast<const char *>(global_slots.data()), global_slots.size() * sizeof(uint32_t));
      if (!out) {
        LOG(ERROR) << "Short write while creating merged reorder map: " << temp_path;
        out.close();
        std::remove(temp_path.c_str());
        return -1;
      }
    }
    out.flush();
    out.close();
    if (!out || cursor != global_n || std::rename(temp_path.c_str(), output_path.c_str()) != 0) {
      LOG(ERROR) << "Failed to publish merged reorder map: " << output_path;
      std::remove(temp_path.c_str());
      return -1;
    }
    LOG(INFO) << "Merged reorder map written: " << output_path << " global_R=" << global_R
              << " C=" << global_C << " partitions=" << global_partitions
              << " unique_global_ids=" << global_order.size()
              << " shard_memberships=" << membership_count
              << " deduplicated_overlaps=" << duplicate_global_ids;
    return 0;
  }

  template<typename T>
  int build_merged_vamana_index(std::string base_file, pipeann::Metric _compareMetric, unsigned L, unsigned R,
                                double sampling_rate, double ram_budget, std::string mem_index_path,
                                std::string medoids_file, std::string centroids_file, const char *tag_file) {
    size_t base_num, base_dim;
    pipeann::get_bin_metadata(base_file, base_num, base_dim);

    double full_index_ram = estimate_ram_usage(base_num, base_dim, sizeof(T), R);
    if (full_index_ram < ram_budget * 1024 * 1024 * 1024) {
      LOG(INFO) << "Full index fits in RAM, building in one shot";
      pipeann::IndexBuildParameters paras;
      paras.set(R, L, 750, 1.2, 0, true);

      auto _pvamanaIndex = std::make_unique<pipeann::Index<T>>(_compareMetric, base_dim);
      // For SSD index, data is pre-normalized for correct PQ initialization, so normalize should be set to false.
      _pvamanaIndex->build(base_file.c_str(), base_num, paras, tag_file, false);
      _pvamanaIndex->save(mem_index_path.c_str());
      // Save partition file with the disk index prefix (strip "_mem.index" suffix).
      std::string part_prefix = mem_index_path.substr(0, mem_index_path.size() - 10);
      _pvamanaIndex->save_reorder_partition(part_prefix);
      std::remove(medoids_file.c_str());
      std::remove(centroids_file.c_str());
      return 0;
    }

    std::string merged_index_prefix = mem_index_path + "_tempFiles";
    int num_parts =
        partition_with_ram_budget<T>(base_file, sampling_rate, ram_budget, 2 * R / 3, merged_index_prefix, 2);

    std::string cur_centroid_filepath = merged_index_prefix + "_centroids.bin";
    std::rename(cur_centroid_filepath.c_str(), centroids_file.c_str());

    for (int p = 0; p < num_parts; p++) {
      std::string shard_base_file = merged_index_prefix + "_subshard-" + std::to_string(p) + ".bin";
      std::string shard_index_file = merged_index_prefix + "_subshard-" + std::to_string(p) + "_mem.index";

      pipeann::IndexBuildParameters paras;
      paras.set(2 * R / 3, L, 750, 1.2, 0, false);
      uint64_t shard_base_dim, shard_base_pts;
      get_bin_metadata(shard_base_file, shard_base_pts, shard_base_dim);
      auto _pvamanaIndex = std::make_unique<pipeann::Index<T>>(_compareMetric, shard_base_dim);
      _pvamanaIndex->build(shard_base_file.c_str(), shard_base_pts, paras, nullptr, false);
      _pvamanaIndex->save(shard_index_file.c_str());
      const std::string shard_prefix = shard_index_file.substr(0, shard_index_file.size() - 10);
      _pvamanaIndex->save_reorder_partition(shard_prefix);
    }

    const int merge_rc = pipeann::merge_shards(merged_index_prefix + "_subshard-", "_mem.index", merged_index_prefix + "_subshard-",
                                                "_ids_uint32.bin", num_parts, R, mem_index_path, medoids_file);
    if (merge_rc != 0) return merge_rc;
    const std::string global_prefix = mem_index_path.substr(0, mem_index_path.size() - 10);
    const int map_rc = save_merged_reorder_partition(global_prefix, merged_index_prefix, num_parts, R, base_num);
    if (map_rc != 0) return map_rc;

    // delete tempFiles
    for (int p = 0; p < num_parts; p++) {
      std::string shard_base_file = merged_index_prefix + "_subshard-" + std::to_string(p) + ".bin";
      std::string shard_id_file = merged_index_prefix + "_subshard-" + std::to_string(p) + "_ids_uint32.bin";
      std::string shard_index_file = merged_index_prefix + "_subshard-" + std::to_string(p) + "_mem.index";
      // Required if Index.cpp thinks we are building a multi-file index.
      std::string shard_index_file_data = shard_index_file + ".data";
      std::string shard_partition_file = merged_index_prefix + "_subshard-" + std::to_string(p) + "_partition.bin.dgai";

      std::remove(shard_base_file.c_str());
      std::remove(shard_id_file.c_str());
      std::remove(shard_index_file.c_str());
      std::remove(shard_index_file_data.c_str());
      std::remove(shard_partition_file.c_str());
    }
    return 0;
  }

  // if single_index format is true, we assume that the entire mem index is in
  // mem_index_file, and the entire disk index will be in output_file.
  template<typename T, typename TagT>
  void create_disk_layout(const std::string &mem_index_file, const std::string &base_file, const std::string &tag_file,
                          const std::string &output_file, AbstractLabel *label) {
    constexpr uint64_t kBlkSize = 64 * 1024 * 1024;

    // Open input files
    cached_ifstream base_reader;
    std::ifstream vamana_reader;
    base_reader.open(base_file, kBlkSize);
    vamana_reader.open(mem_index_file, std::ios::binary);

    // Read base file header
    uint32_t npts, ndims;
    base_reader.read((char *) &npts, sizeof(uint32_t));
    base_reader.read((char *) &ndims, sizeof(uint32_t));

    // Read vamana index header
    size_t index_file_size;
    uint32_t width, medoid;
    uint64_t vamana_frozen_num = 0;
    vamana_reader.read((char *) &index_file_size, sizeof(uint64_t));
    vamana_reader.read((char *) &width, sizeof(uint32_t));
    vamana_reader.read((char *) &medoid, sizeof(uint32_t));
    vamana_reader.read((char *) &vamana_frozen_num, sizeof(uint64_t));

    uint64_t label_size = (label != nullptr) ? label->label_size() : 0;

    // Compute disk layout parameters and build metadata
    uint64_t max_node_len = ((uint64_t) width + 1) * sizeof(uint32_t) + ndims * sizeof(T) + label_size;
    uint64_t nnodes_per_sector = SECTOR_LEN / max_node_len;  // 0 if max_node_len > SECTOR_LEN
    SSDIndexMetadata<T> meta(npts, ndims, medoid, max_node_len, nnodes_per_sector, label_size);
    meta.print();

    // Allocate sector buffer
    uint64_t bytes_per_write = nnodes_per_sector > 0 ? SECTOR_LEN : ROUND_UP(max_node_len, SECTOR_LEN);
    uint64_t nodes_per_write = nnodes_per_sector > 0 ? nnodes_per_sector : 1;
    std::unique_ptr<char[]> sector_buf = std::make_unique<char[]>(bytes_per_write);

    // Create output file and write empty first sector (metadata placeholder)
    std::remove(output_file.c_str());
    cached_ofstream diskann_writer;
    diskann_writer.open(output_file, kBlkSize);
    memset(sector_buf.get(), 0, SECTOR_LEN);
    diskann_writer.write(sector_buf.get(), SECTOR_LEN);

    // Helper lambda to create DiskNode from buffer
    auto disk_node_at = [&](char *buf, uint32_t loc) -> DiskNode<T> { return DiskNode<T>(buf, loc, meta); };

    // Write all nodes
    for (uint64_t cur_node_id = 0; cur_node_id < meta.npoints;) {
      memset(sector_buf.get(), 0, bytes_per_write);

      uint64_t nodes_this_write = std::min(nodes_per_write, meta.npoints - cur_node_id);
      for (uint64_t i = 0; i < nodes_this_write; i++, cur_node_id++) {
        DiskNode<T> node = disk_node_at(sector_buf.get(), cur_node_id);

        // Read coords directly into DiskNode
        base_reader.read((char *) node.coords, meta.data_dim * sizeof(T));

        // Read nnbrs from vamana index
        uint32_t nnbrs_read;
        vamana_reader.read((char *) &nnbrs_read, sizeof(uint32_t));
        if (nnbrs_read == 0) {
          LOG(ERROR) << "Found point with no out-neighbors; Point#: " << cur_node_id;
          exit(-1);
        }

        // Read neighbors directly into DiskNode (truncate if exceeds width)
        uint32_t nnbrs_to_write = std::min(nnbrs_read, width);
        vamana_reader.read((char *) node.nbrs, nnbrs_to_write * sizeof(uint32_t));
        if (nnbrs_read > width) {
          vamana_reader.seekg((nnbrs_read - width) * sizeof(uint32_t), vamana_reader.cur);
        }
        node.nnbrs = nnbrs_to_write;

        if (label_size > 0) {
          label->write(static_cast<uint32_t>(cur_node_id), node.labels);
        }
      }

      diskann_writer.write(sector_buf.get(), bytes_per_write);
      if (cur_node_id % 100000 < nodes_per_write) {
        LOG(INFO) << "Nodes written: " << cur_node_id << "/" << meta.npoints;
      }
    }
    diskann_writer.close();

    // Handle tags file
    bool tags_enabled = !tag_file.empty();
    if (vamana_frozen_num > 0 || tags_enabled) {
      if (!file_exists(tag_file)) {
        LOG(ERROR) << "Tag file " << tag_file << " does not exist. Exiting...";
        exit(-1);
      }
      std::unique_ptr<TagT[]> mem_index_tags;
      size_t nr, nc;
      pipeann::load_bin<TagT>(tag_file, mem_index_tags, nr, nc, 0);
      if (nr != meta.npoints || nc != 1) {
        LOG(ERROR) << "Tag file dims mismatch: got " << nr << "x" << nc << ", expected " << meta.npoints << "x1";
        crash();
      }
      pipeann::save_bin<TagT>(output_file + ".tags", mem_index_tags.get(), nr, nc);
    }

    // Write metadata to the first sector
    meta.save_to_disk_index(output_file);
    LOG(INFO) << "Output file written.";
  }

  template<typename T, typename TagT>
  bool build_disk_index(const char *dataPath, const char *indexFilePath, uint32_t R, uint32_t L, uint32_t M,
                        uint32_t num_threads, uint32_t bytes_per_nbr, pipeann::Metric _compareMetric,
                        const char *tag_file, AbstractNeighbor<T> *nbr_handler, AbstractLabel *label) {
    std::string dataFilePath(dataPath);
    std::string index_prefix_path(indexFilePath);
    std::string mem_index_path = index_prefix_path + "_mem.index";
    std::string disk_index_path = index_prefix_path + "_disk.index";
    std::string medoids_path = disk_index_path + "_medoids.bin";
    std::string centroids_path = disk_index_path + "_centroids.bin";

    if (num_threads != 0) {
      omp_set_num_threads(num_threads);
    }

    LOG(INFO) << "Starting index build: R=" << R << " L=" << L << " Build RAM budget: " << M << "GB T: " << num_threads
              << " bytes per neighbor: " << bytes_per_nbr << " Final index will be in multiple files";

    std::string normalized_file_path = dataFilePath;
    // Normalize data for cosine metric.
    if (_compareMetric == pipeann::Metric::COSINE) {
      normalized_file_path = std::string(indexFilePath) + "_data.normalized.bin";
      normalize_data_file<T>(dataFilePath, normalized_file_path);
    }

    auto s = std::chrono::high_resolution_clock::now();
    double p_val;
#ifndef SKIP_BUILD_PQ
    nbr_handler->build(index_prefix_path, normalized_file_path, bytes_per_nbr);
    p_val = nbr_handler->get_sample_p();
#else
    LOG(INFO) << "Skipping PQ build (-DSKIP_BUILD_PQ)";
    // Compute p_val directly from data file metadata (same logic as get_sample_p()).
    uint64_t data_npts, data_ndims;
    pipeann::get_bin_metadata(normalized_file_path, data_npts, data_ndims);
    constexpr double kTrainingFraction = 0.1;
    constexpr size_t kMaxTrainingSize = 256000;
    auto training_set_size = (uint32_t) std::min((size_t) std::round(kTrainingFraction * data_npts), kMaxTrainingSize);
    if (training_set_size == 0) training_set_size = 1;
    p_val = (double) training_set_size / (double) data_npts;
#endif

#ifdef SKIP_BUILD_GRAPH
    exit(0);
#endif

    auto start = std::chrono::high_resolution_clock::now();
    const int build_rc = pipeann::build_merged_vamana_index<T>(normalized_file_path, _compareMetric, L, R, p_val, M, mem_index_path,
                                                               medoids_path, centroids_path, tag_file);
    if (build_rc != 0) {
      LOG(ERROR) << "Vamana build/merge/reorder-map creation failed with code " << build_rc;
      return false;
    }
    auto end = std::chrono::high_resolution_clock::now();
    LOG(INFO) << "Vamana index built in: " << std::chrono::duration<double>(end - start).count() << "s.";

    if (tag_file == nullptr) {
      pipeann::create_disk_layout<T, TagT>(mem_index_path, normalized_file_path, "", disk_index_path, label);
    } else {
      std::string tag_filename = std::string(tag_file);
      pipeann::create_disk_layout<T, TagT>(mem_index_path, normalized_file_path, tag_filename, disk_index_path, label);
    }

    LOG(INFO) << "Deleting memory index file: " << mem_index_path;
    std::remove(mem_index_path.c_str());
    // TODO: This is poor design. The decision to add the ".data" prefix
    // is taken by build_vamana_index. So, we shouldn't repeate it here.
    // Checking to see if we can merge the data and index into one file.
    std::remove((mem_index_path + ".data").c_str());
    if (normalized_file_path != dataFilePath) {
      // then we created a normalized vector file. Delete it.
      LOG(INFO) << "Deleting normalized vector file: " << normalized_file_path;
      std::remove(normalized_file_path.c_str());
    }

    auto e = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> diff = e - s;
    LOG(INFO) << "Indexing time: " << diff.count();
    return true;
  }

  template void create_disk_layout<int8_t, uint32_t>(const std::string &mem_index_file, const std::string &base_file,
                                                     const std::string &tag_file, const std::string &output_file,
                                                     AbstractLabel *label);
  template void create_disk_layout<uint8_t, uint32_t>(const std::string &mem_index_file, const std::string &base_file,
                                                      const std::string &tag_file, const std::string &output_file,
                                                      AbstractLabel *label);
  template void create_disk_layout<float, uint32_t>(const std::string &mem_index_file, const std::string &base_file,
                                                    const std::string &tag_file, const std::string &output_file,
                                                    AbstractLabel *label);

  template bool build_disk_index<int8_t, uint32_t>(const char *dataPath, const char *indexFilePath, uint32_t R,
                                                   uint32_t L, uint32_t M, uint32_t num_threads, uint32_t bytes_per_nbr,
                                                   pipeann::Metric _compareMetric, const char *tag_file,
                                                   AbstractNeighbor<int8_t> *nbr_handler, AbstractLabel *label);
  template bool build_disk_index<uint8_t, uint32_t>(const char *dataPath, const char *indexFilePath, uint32_t R,
                                                    uint32_t L, uint32_t M, uint32_t num_threads,
                                                    uint32_t bytes_per_nbr, pipeann::Metric _compareMetric,
                                                    const char *tag_file, AbstractNeighbor<uint8_t> *nbr_handler,
                                                    AbstractLabel *label);
  template bool build_disk_index<float, uint32_t>(const char *dataPath, const char *indexFilePath, uint32_t R,
                                                  uint32_t L, uint32_t M, uint32_t num_threads, uint32_t bytes_per_nbr,
                                                  pipeann::Metric _compareMetric, const char *tag_file,
                                                  AbstractNeighbor<float> *nbr_handler, AbstractLabel *label);

  template int build_merged_vamana_index<int8_t>(std::string base_file, pipeann::Metric _compareMetric, unsigned L,
                                                 unsigned R, double sampling_rate, double ram_budget,
                                                 std::string mem_index_path, std::string medoids_path,
                                                 std::string centroids_file, const char *tag_file);
  template int build_merged_vamana_index<float>(std::string base_file, pipeann::Metric _compareMetric, unsigned L,
                                                unsigned R, double sampling_rate, double ram_budget,
                                                std::string mem_index_path, std::string medoids_path,
                                                std::string centroids_file, const char *tag_file);
  template int build_merged_vamana_index<uint8_t>(std::string base_file, pipeann::Metric _compareMetric, unsigned L,
                                                  unsigned R, double sampling_rate, double ram_budget,
                                                  std::string mem_index_path, std::string medoids_path,
                                                  std::string centroids_file, const char *tag_file);

  template void normalize_data_file<float>(const std::string &, const std::string &);
  template void normalize_data_file<uint8_t>(const std::string &, const std::string &);
  template void normalize_data_file<int8_t>(const std::string &, const std::string &);
};  // namespace pipeann
