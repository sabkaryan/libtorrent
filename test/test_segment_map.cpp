/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"

#include "libtorrent/aux_/segment_map.hpp"
#include "libtorrent/aux_/path.hpp"
#include "libtorrent/file_storage.hpp"

#include <climits>
#include <vector>

using namespace lt;

namespace {

file_storage make_fs(std::vector<std::pair<std::int64_t, bool>> const& files, int const piece_length)
{
	file_storage fs;
	int n = 0;
	for (auto const& f : files)
	{
		fs.add_file(combine_path("t", std::to_string(n++)), f.first
			, f.second ? file_storage::flag_pad_file : file_flags_t{});
	}
	fs.set_piece_length(piece_length);
	fs.set_num_pieces(aux::calc_num_pieces(fs));
	return fs;
}

std::vector<aux::segment_part> parts(aux::segment_map const& m, file_index_t const file
	, std::int64_t const offset, std::int64_t const len)
{
	std::vector<aux::segment_part> ret;
	m.for_each_part(file, offset, len, [&](aux::segment_part const& p)
	{
		ret.push_back(p);
		return true;
	});
	return ret;
}

std::vector<std::int64_t> cells_of(std::vector<aux::segment_part> const& v)
{
	std::vector<std::int64_t> ret;
	for (auto const& p : v) ret.push_back(p.cell);
	return ret;
}

std::vector<std::int64_t> offsets_of(std::vector<aux::segment_part> const& v)
{
	std::vector<std::int64_t> ret;
	for (auto const& p : v) ret.push_back(p.segment_offset);
	return ret;
}

std::vector<std::int64_t> lengths_of(std::vector<aux::segment_part> const& v)
{
	std::vector<std::int64_t> ret;
	for (auto const& p : v) ret.push_back(p.length);
	return ret;
}

using v64 = std::vector<std::int64_t>;

// pieces of 4 bytes, cells of 2 pieces; file 1 starts at byte 3 and has 14 bytes
auto const p4k2 = make_fs({{3, false}, {14, false}}, 4);

} // anonymous namespace

TORRENT_TEST(unaligned_file_clips_absolute_cells)
{
	aux::segment_map const m(p4k2, 8);
	auto const v = parts(m, file_index_t{1}, 0, 14);
	TEST_CHECK(cells_of(v) == (v64{0, 1, 2}));
	TEST_CHECK(offsets_of(v) == (v64{0, 0, 0}));
	TEST_CHECK(lengths_of(v) == (v64{5, 8, 1}));

	TEST_CHECK(m.cells(file_index_t{1}) == std::make_pair(std::int64_t{0}, std::int64_t{3}));
	TEST_EQUAL(m.segment_file_offset(file_index_t{1}, 0), 0);
	TEST_EQUAL(m.segment_file_offset(file_index_t{1}, 1), 5);
	TEST_EQUAL(m.segment_file_offset(file_index_t{1}, 2), 13);
	TEST_EQUAL(m.segment_length(file_index_t{1}, 0), 5);
	TEST_EQUAL(m.segment_length(file_index_t{1}, 1), 8);
	TEST_EQUAL(m.segment_length(file_index_t{1}, 2), 1);

	TEST_CHECK(m.cell_pieces(0) == std::make_pair(piece_index_t{0}, piece_index_t{1}));
	TEST_CHECK(m.cell_pieces(1) == std::make_pair(piece_index_t{2}, piece_index_t{3}));
	TEST_CHECK(m.cell_pieces(2) == std::make_pair(piece_index_t{4}, piece_index_t{4}));

	// [first, end): a piece is listed if any of its bytes is in the segment
	TEST_CHECK(m.segment_pieces(file_index_t{0}, 0) == std::make_pair(piece_index_t{0}, piece_index_t{1}));
	TEST_CHECK(m.segment_pieces(file_index_t{1}, 0) == std::make_pair(piece_index_t{0}, piece_index_t{2}));
	TEST_CHECK(m.segment_pieces(file_index_t{1}, 1) == std::make_pair(piece_index_t{2}, piece_index_t{4}));
	TEST_CHECK(m.segment_pieces(file_index_t{1}, 2) == std::make_pair(piece_index_t{4}, piece_index_t{5}));

	TEST_EQUAL(m.segment_name(file_index_t{1}, 0, ".seg"), "f1-s0.seg");
	TEST_EQUAL(m.segment_name(file_index_t{1}, 2, ""), "f1-s2");
}

TORRENT_TEST(range_through_three_segments)
{
	aux::segment_map const m(p4k2, 8);
	auto const v = parts(m, file_index_t{1}, 4, 10);
	TEST_CHECK(cells_of(v) == (v64{0, 1, 2}));
	TEST_CHECK(offsets_of(v) == (v64{4, 0, 0}));
	TEST_CHECK(lengths_of(v) == (v64{1, 8, 1}));

	auto const inner = parts(m, file_index_t{1}, 6, 3);
	TEST_CHECK(cells_of(inner) == (v64{1}));
	TEST_CHECK(offsets_of(inner) == (v64{1}));
	TEST_CHECK(lengths_of(inner) == (v64{3}));
}

TORRENT_TEST(for_each_part_stops_when_asked)
{
	aux::segment_map const m(p4k2, 8);
	int calls = 0;
	m.for_each_part(file_index_t{1}, 0, 14, [&](aux::segment_part const&)
	{
		++calls;
		return false;
	});
	TEST_EQUAL(calls, 1);
}

TORRENT_TEST(adjacent_files_keep_both_shares_of_a_common_piece)
{
	aux::segment_map const m(p4k2, 8);
	auto const left = parts(m, file_index_t{0}, 0, 3);
	auto const right = parts(m, file_index_t{1}, 0, 1);
	TEST_CHECK(cells_of(left) == (v64{0}));
	TEST_CHECK(lengths_of(left) == (v64{3}));
	TEST_CHECK(cells_of(right) == (v64{0}));
	TEST_CHECK(offsets_of(right) == (v64{0}));
	TEST_EQUAL(m.segment_name(file_index_t{0}, 0, ".seg"), "f0-s0.seg");
}

TORRENT_TEST(aligned_end_does_not_claim_the_next_cell)
{
	auto const fs = make_fs({{8, false}, {8, false}}, 4);
	aux::segment_map const m(fs, 8);
	TEST_CHECK(m.cells(file_index_t{1}) == std::make_pair(std::int64_t{1}, std::int64_t{2}));
	auto const v = parts(m, file_index_t{1}, 0, 8);
	TEST_CHECK(cells_of(v) == (v64{1}));
	TEST_CHECK(lengths_of(v) == (v64{8}));
	TEST_EQUAL(m.segment_length(file_index_t{1}, 1), 8);
	TEST_CHECK(m.cells(file_index_t{0}) == std::make_pair(std::int64_t{0}, std::int64_t{1}));
}

TORRENT_TEST(empty_and_pad_files_have_no_segments)
{
	auto const fs = make_fs({{3, false}, {0, false}, {5, true}, {6, false}}, 4);
	aux::segment_map const m(fs, 8);
	auto const empty = m.cells(file_index_t{1});
	TEST_EQUAL(empty.first, empty.second);
	auto const pad = m.cells(file_index_t{2});
	TEST_EQUAL(pad.first, pad.second);
	TEST_CHECK(m.cells(file_index_t{3}) == std::make_pair(std::int64_t{1}, std::int64_t{2}));
	TEST_CHECK(parts(m, file_index_t{3}, 6, 0).empty());
}

TORRENT_TEST(large_offsets_keep_64_bit_coordinates)
{
	auto const fs = make_fs({{4294967299, false}, {14, false}}, 4);
	aux::segment_map const m(fs, 8);
	auto const v = parts(m, file_index_t{1}, 4, 10);
	TEST_CHECK(cells_of(v) == (v64{536870912, 536870913, 536870914}));
	TEST_CHECK(offsets_of(v) == (v64{4, 0, 0}));
	TEST_CHECK(lengths_of(v) == (v64{1, 8, 1}));
	TEST_CHECK(m.cell_pieces(536870912)
		== std::make_pair(piece_index_t{1073741824}, piece_index_t{1073741825}));
	TEST_EQUAL(m.segment_name(file_index_t{1}, 536870913, ".seg"), "f1-s536870913.seg");
}

TORRENT_TEST(largest_piece_index)
{
	auto const fs = make_fs({{std::int64_t{INT_MAX - 1} * 4, false}, {4, false}}, 4);
	aux::segment_map const m(fs, 8);
	auto const c = m.cells(file_index_t{1});
	TEST_EQUAL(c.second - c.first, 1);
	TEST_CHECK(m.cell_pieces(c.first)
		== std::make_pair(piece_index_t{INT_MAX - 1}, piece_index_t{INT_MAX - 1}));
}

TORRENT_TEST(valid_size_and_suffix)
{
	TEST_CHECK(aux::segment_map::valid_size(0, 4));
	TEST_CHECK(aux::segment_map::valid_size(8, 4));
	TEST_CHECK(aux::segment_map::valid_size(4, 4));
	TEST_CHECK(!aux::segment_map::valid_size(6, 4));
	TEST_CHECK(!aux::segment_map::valid_size(-8, 4));
	TEST_CHECK(!aux::segment_map::valid_size(8, 0));

	TEST_CHECK(aux::segment_map::valid_suffix(""));
	TEST_CHECK(aux::segment_map::valid_suffix(".seg"));
	TEST_CHECK(!aux::segment_map::valid_suffix("/x"));
	TEST_CHECK(!aux::segment_map::valid_suffix("a\\b"));
	TEST_CHECK(!aux::segment_map::valid_suffix("a:b"));
	TEST_CHECK(!aux::segment_map::valid_suffix(std::string("a\0b", 3)));
}

TORRENT_TEST(disabled_by_default)
{
	aux::segment_map const m;
	TEST_CHECK(!m.enabled());
	aux::segment_map const whole(p4k2, 0);
	TEST_CHECK(!whole.enabled());
}
