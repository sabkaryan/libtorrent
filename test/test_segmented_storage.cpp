/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"
#include "settings.hpp"
#include "setup_transfer.hpp"

#include "libtorrent/aux_/pread_storage.hpp"
#include "libtorrent/aux_/file_pool.hpp"
#include "libtorrent/aux_/path.hpp"
#include "libtorrent/aux_/directory.hpp"
#include "libtorrent/aux_/random.hpp"
#include "libtorrent/aux_/session_settings.hpp"
#include "libtorrent/aux_/open_mode.hpp"
#include "libtorrent/file_storage.hpp"
#include "libtorrent/hasher.hpp"
#include "libtorrent/session.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/create_torrent.hpp"
#include "libtorrent/torrent_info.hpp"
#include "libtorrent/storage_defs.hpp"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <iterator>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <vector>

using namespace lt;
using lt::aux::pread_storage;

namespace {

// pieces of 16 kiB, cells of two pieces. The files are cut by the cells at
// absolute offsets 32768 and 65536:
//   f0-s0: [0, 10000)          10000 bytes
//   f1-s0: [10000, 32768)      22768 bytes
//   f1-s1: [32768, 60000)      27232 bytes
//   f2-s1: [60000, 65536)       5536 bytes
//   f2-s2: [65536, 80000)      14464 bytes
int const piece_size = 0x4000;
std::int64_t const segment_size = 2 * piece_size;
std::int64_t const total_size = 80000;

std::map<std::string, std::int64_t> const expected_segments = {
	{"f0-s0.seg", 10000},
	{"f1-s0.seg", 22768},
	{"f1-s1.seg", 27232},
	{"f2-s1.seg", 5536},
	{"f2-s2.seg", 14464},
};

file_storage make_fs()
{
	file_storage fs;
	fs.add_file(combine_path("t", "a"), 10000);
	fs.add_file(combine_path("t", "b"), 50000);
	fs.add_file(combine_path("t", "c"), 20000);
	fs.set_piece_length(piece_size);
	fs.set_num_pieces(aux::calc_num_pieces(fs));
	return fs;
}

struct fixture
{
	explicit fixture(std::string const& name, int const pool_size = 40
		, aux::vector<download_priority_t, file_index_t> prio = {})
		: save_path(combine_path(current_working_directory(), name))
		, fs(make_fs())
		, priorities(std::move(prio))
		, pool(pool_size)
		, data(std::size_t(total_size))
	{
		error_code ec;
		remove_all(save_path, ec);
		create_directory(save_path, ec);
		aux::random_bytes(data);

		storage_params p{fs, rf, save_path, {}, storage_mode_sparse
			, priorities, sha1_hash("01234567890123456789"), true, false};
		p.segment_size = segment_size;
		p.segment_suffix = ".seg";
		st = std::make_shared<pread_storage>(p, pool);
	}

	piece_index_t end_piece() const { return fs.end_piece(); }
	int piece_len(piece_index_t const p) const { return fs.piece_size(p); }
	span<char> piece_data(piece_index_t const p)
	{
		return span<char>(data).subspan(static_cast<int>(p) * piece_size, piece_len(p));
	}

	// writes each piece as two buffers, split at an odd offset
	void write_all()
	{
		for (piece_index_t p(0); p < end_piece(); ++p)
		{
			span<char> const d = piece_data(p);
			std::array<span<char const>, 2> const bufs{{d.first(1000), d.subspan(1000)}};
			storage_error se;
			int const ret = st->write(sett, bufs, p, 0, aux::open_mode::write, {}, se);
			TEST_CHECK(!se);
			if (se) std::printf("write: %s\n", se.ec.message().c_str());
			TEST_EQUAL(ret, piece_len(p));
		}
	}

	std::map<std::string, std::int64_t> listing() const
	{
		std::map<std::string, std::int64_t> ret;
		error_code ec;
		for (aux::directory i(save_path, ec); !i.done(); i.next(ec))
		{
			std::string const f = i.file();
			if (f == "." || f == "..") continue;
			file_status s;
			stat_file(combine_path(save_path, f), &s, ec);
			ret[f] = s.file_size;
		}
		return ret;
	}

	std::string save_path;
	file_storage fs;
	renamed_files rf;
	aux::vector<download_priority_t, file_index_t> priorities;
	aux::file_pool pool;
	aux::session_settings sett;
	std::vector<char> data;
	std::shared_ptr<pread_storage> st;
};

void check_contents(fixture& f)
{
	for (piece_index_t p(0); p < f.end_piece(); ++p)
	{
		std::vector<char> a(std::size_t(f.piece_len(p)));
		storage_error se;
		int ret = f.st->read(f.sett, a, p, 0, aux::open_mode::read_only, {}, se);
		TEST_CHECK(!se);
		TEST_EQUAL(ret, f.piece_len(p));
		TEST_CHECK(span<char>(a) == f.piece_data(p));

		std::vector<char> b(std::size_t(f.piece_len(p)));
		std::array<span<char>, 2> const bufs{{span<char>(b).first(333), span<char>(b).subspan(333)}};
		ret = f.st->readv(f.sett, bufs, p, 0, aux::open_mode::read_only, {}, se);
		TEST_CHECK(!se);
		TEST_EQUAL(ret, f.piece_len(p));
		TEST_CHECK(span<char>(b) == f.piece_data(p));

		hasher ph;
		ret = f.st->hash(f.sett, ph, f.piece_len(p), p, 0, aux::open_mode::read_only, {}, se);
		TEST_CHECK(!se);
		TEST_EQUAL(ret, f.piece_len(p));
		TEST_CHECK(ph.final() == hasher(f.piece_data(p)).final());
	}
}

} // anonymous namespace

TORRENT_TEST(write_read_hash_through_segments)
{
	fixture f("segmented_rw");
	storage_error se;
	TEST_CHECK(!f.st->has_any_file(se));
	TEST_CHECK(!se);
	f.st->initialize(f.sett, se);
	TEST_CHECK(!se);
	// nothing is created up front
	TEST_CHECK(f.listing().empty());

	f.write_all();
	TEST_CHECK(f.listing() == expected_segments);
	// the names in the metadata are not used
	error_code ec;
	TEST_CHECK(!exists(combine_path(f.save_path, "t"), ec));

	check_contents(f);
	TEST_CHECK(f.st->has_any_file(se));
	TEST_CHECK(!se);

	// a read across the boundary of cells 0 and 1, inside file 1
	std::vector<char> seam(2000);
	int const ret = f.st->read(f.sett, seam, piece_index_t{1}, piece_size - 1000
		, aux::open_mode::read_only, {}, se);
	TEST_CHECK(!se);
	TEST_EQUAL(ret, 2000);
	TEST_CHECK(span<char>(seam) == span<char>(f.data).subspan(2 * piece_size - 1000, 2000));
}

// three buffers across the boundary of cells 0 and 1, inside file 1: the
// boundary falls inside the second buffer
TORRENT_TEST(vectors_across_a_segment_boundary)
{
	fixture f("segmented_seam");
	storage_error se;
	f.st->initialize(f.sett, se);
	TEST_CHECK(!se);

	std::int64_t const start = 2 * piece_size - 1000;
	span<char> const src = span<char>(f.data).subspan(start, 2000);
	std::array<span<char const>, 3> const wbufs{{src.first(700), src.subspan(700, 600)
		, src.subspan(1300)}};
	int ret = f.st->write(f.sett, wbufs, piece_index_t{1}, piece_size - 1000
		, aux::open_mode::write, {}, se);
	TEST_CHECK(!se);
	TEST_EQUAL(ret, 2000);

	std::vector<char> plain(2000);
	ret = f.st->read(f.sett, plain, piece_index_t{1}, piece_size - 1000
		, aux::open_mode::read_only, {}, se);
	TEST_CHECK(!se);
	TEST_EQUAL(ret, 2000);
	TEST_CHECK(span<char>(plain) == src);

	std::vector<char> v(2000);
	std::array<span<char>, 3> const rbufs{{span<char>(v).first(700)
		, span<char>(v).subspan(700, 600), span<char>(v).subspan(1300)}};
	ret = f.st->readv(f.sett, rbufs, piece_index_t{1}, piece_size - 1000
		, aux::open_mode::read_only, {}, se);
	TEST_CHECK(!se);
	TEST_EQUAL(ret, 2000);
	TEST_CHECK(span<char>(v) == src);

	auto const l = f.listing();
	TEST_EQUAL(l.size(), 2);
	TEST_EQUAL(l.count("f1-s0.seg"), 1);
	TEST_EQUAL(l.count("f1-s1.seg"), 1);
}

TORRENT_TEST(hash2_reads_segments)
{
	fixture f("segmented_hash2");
	f.write_all();
	storage_error se;
	// piece 2 is file 1 bytes [22768, 39152), in cell 1
	hasher256 ph;
	int const ret = f.st->hash2(f.sett, ph, 0x4000, piece_index_t{2}, 0
		, aux::open_mode::read_only, {}, se);
	TEST_CHECK(!se);
	if (se) std::printf("hash2: %s\n", se.ec.message().c_str());
	TEST_EQUAL(ret, 0x4000);
	TEST_CHECK(ph.final() == hasher256(f.piece_data(piece_index_t{2})).final());
}

TORRENT_TEST(segments_survive_a_small_file_pool)
{
	// the pool holds one handle at a time, every part evicts the previous one
	fixture f("segmented_small_pool", 2);
	f.write_all();
	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);
	storage_error se;
	f.st->release_files(se);
	TEST_CHECK(!se);
	check_contents(f);
}

TORRENT_TEST(short_read_is_an_error)
{
	fixture f("segmented_short");
	// the first 1000 bytes of piece 2, at the start of f1-s1
	span<char> const d = f.piece_data(piece_index_t{2});
	std::array<span<char const>, 1> const bufs{{d.first(1000)}};
	storage_error se;
	int ret = f.st->write(f.sett, bufs, piece_index_t{2}, 0, aux::open_mode::write, {}, se);
	TEST_CHECK(!se);
	TEST_EQUAL(ret, 1000);
	// the segment is as long as what was written
	auto const l = f.listing();
	TEST_EQUAL(l.size(), 1);
	TEST_CHECK(l.count("f1-s1.seg") == 1 && l.at("f1-s1.seg") == 1000);

	std::vector<char> a(2000);
	ret = f.st->read(f.sett, a, piece_index_t{2}, 0, aux::open_mode::read_only, {}, se);
	TEST_CHECK(se.ec == errors::file_too_short);
	TEST_CHECK(se.file() == file_index_t{1});

	se = storage_error();
	hasher ph;
	f.st->hash(f.sett, ph, 2000, piece_index_t{2}, 0, aux::open_mode::read_only, {}, se);
	TEST_CHECK(se.ec == errors::file_too_short);

	// a segment never written
	se = storage_error();
	std::vector<char> b(100);
	f.st->read(f.sett, b, piece_index_t{0}, 0, aux::open_mode::read_only, {}, se);
	TEST_CHECK(se.ec == boost::system::errc::no_such_file_or_directory);
	TEST_CHECK(se.file() == file_index_t{0});
}

TORRENT_TEST(priority_zero_writes_to_segments)
{
	aux::vector<download_priority_t, file_index_t> prio(3, default_priority);
	prio[file_index_t{1}] = dont_download;
	fixture f("segmented_prio0", 40, prio);
	storage_error se;
	f.st->initialize(f.sett, se);
	TEST_CHECK(!se);
	f.write_all();
	// no part file, file 1's bytes are in its segments
	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);

	// 0 -> 1 moves nothing
	aux::vector<download_priority_t, file_index_t> up(3, default_priority);
	f.st->set_file_priority(f.sett, up, se);
	TEST_CHECK(!se);
	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);

	// 1 -> 0 keeps the bytes in place
	f.st->set_file_priority(f.sett, prio, se);
	TEST_CHECK(!se);
	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);
}

TORRENT_TEST(move_and_rename_are_refused)
{
	fixture f("segmented_move");
	f.write_all();
	std::string const target = combine_path(current_working_directory(), "segmented_move_to");
	error_code ec;
	remove_all(target, ec);

	storage_error se;
	auto const [ret, path] = f.st->move_storage(target, move_flags_t::always_replace_files, se);
	TEST_CHECK(se.ec == boost::system::errc::operation_not_supported);
	TEST_CHECK(ret == disk_status::fatal_disk_error);
	TEST_EQUAL(path, f.save_path);
	TEST_CHECK(!exists(target, ec));

	se = storage_error();
	f.st->rename_file(file_index_t{1}, "renamed", se);
	TEST_CHECK(se.ec == boost::system::errc::operation_not_supported);
	TEST_CHECK(se.file() == file_index_t{1});

	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);
}

TORRENT_TEST(delete_files_removes_only_own_segments)
{
	fixture f("segmented_delete");
	f.write_all();
	std::string const other = combine_path(f.save_path, "f9-s0.seg");
	{
		std::vector<char> x(10, 'x');
		std::ofstream(other.c_str()).write(x.data(), 10);
	}

	storage_error se;
	f.st->delete_files(session::delete_partfile, se);
	TEST_CHECK(!se);
	TEST_EQUAL(f.listing().size(), expected_segments.size() + 1);

	f.st->delete_files(session::delete_files, se);
	TEST_CHECK(!se);
	auto const l = f.listing();
	TEST_EQUAL(l.size(), 1);
	TEST_CHECK(l.count("f9-s0.seg") == 1);
	error_code ec;
	TEST_CHECK(exists(f.save_path, ec));

	// deleting what is already gone is not an error
	f.st->delete_files(session::delete_files, se);
	TEST_CHECK(!se);
}

TORRENT_TEST(initialize_reports_an_oversized_segment)
{
	fixture f("segmented_oversized");
	{
		std::vector<char> x(5537, 'x');
		std::ofstream(combine_path(f.save_path, "f2-s1.seg").c_str()).write(x.data(), 5537);
	}
	storage_error se;
	status_t const ret = f.st->initialize(f.sett, se);
	TEST_CHECK(!se);
	TEST_CHECK(ret & disk_status::oversized_file);
}

// one segment is closed in the pool and deleted; a write makes it again
TORRENT_TEST(release_segment_closes_and_deletes_one_segment)
{
	fixture f("segmented_release");
	storage_error se;
	f.st->initialize(f.sett, se);
	TEST_CHECK(!se);
	f.write_all();
	check_contents(f);

	auto open_of_file1 = [&] {
		int n = 0;
		for (auto const& o : f.pool.get_status(f.st->storage_index()))
			if (o.file_index == file_index_t{1}) ++n;
		return n;
	};
	TEST_EQUAL(open_of_file1(), 2);

	f.st->release_segment(file_index_t{1}, 1, se);
	TEST_CHECK(!se);
	TEST_EQUAL(open_of_file1(), 1);
	auto expected = expected_segments;
	expected.erase("f1-s1.seg");
	TEST_CHECK(f.listing() == expected);

	// again: it is not there
	f.st->release_segment(file_index_t{1}, 1, se);
	TEST_CHECK(se.ec == boost::system::errc::no_such_file_or_directory);
	TEST_EQUAL(se.file(), file_index_t{1});
	TEST_EQUAL(se.cell, 1);
	TEST_CHECK(se.operation == operation_t::file_remove);

	// file 0 has no segment in cell 1
	storage_error bad;
	f.st->release_segment(file_index_t{0}, 1, bad);
	TEST_CHECK(bad.ec == boost::system::errc::invalid_argument);
	storage_error bad_file;
	f.st->release_segment(file_index_t{7}, 0, bad_file);
	TEST_CHECK(bad_file.ec == boost::system::errc::invalid_argument);

	// pieces 2 and 3 are written again, into a new segment
	for (piece_index_t p(2); p < piece_index_t(4); ++p)
	{
		span<char> const d = f.piece_data(p);
		std::array<span<char const>, 1> const bufs{{d}};
		storage_error we;
		TEST_EQUAL(f.st->write(f.sett, bufs, p, 0, aux::open_mode::write, {}, we), int(d.size()));
		TEST_CHECK(!we);
	}
	TEST_CHECK(f.listing() == expected_segments);
	check_contents(f);
}

// the segments of the pieces of the resume data are there and long enough
TORRENT_TEST(verify_resume_data_checks_each_segment)
{
	fixture f("segmented_verify");
	storage_error se;
	f.st->initialize(f.sett, se);
	TEST_CHECK(!se);
	f.write_all();
	f.st->release_files(se);

	add_torrent_params rd;
	rd.have_pieces.resize(f.fs.num_pieces(), true);
	TEST_CHECK(f.st->verify_resume_data(rd, {}, se));
	TEST_CHECK(!se);

	// links to the files of other torrents are not supported with segments
	{
		aux::vector<std::string, file_index_t> links(f.fs.num_files());
		links[file_index_t{0}] = "elsewhere";
		storage_error lerr;
		TEST_CHECK(!f.st->verify_resume_data(rd, links, lerr));
		TEST_CHECK(lerr.ec == boost::system::errc::operation_not_supported);
	}

	auto check = [&](add_torrent_params const& p, error_code const& e, int const file
		, std::int64_t const cell)
	{
		storage_error err;
		TEST_CHECK(!f.st->verify_resume_data(p, {}, err));
		TEST_CHECK(err.ec == e || err.ec == e.default_error_condition());
		if (err.ec != e) std::printf("error: %s\n", err.ec.message().c_str());
		TEST_EQUAL(err.file(), file_index_t{file});
		TEST_EQUAL(err.cell, cell);
		TEST_CHECK(err.operation == operation_t::file_stat);
	};

	// piece 4 needs all of f2-s2
	std::string const s2 = combine_path(f.save_path, "f2-s2.seg");
	TEST_EQUAL(::truncate(s2.c_str(), 14463), 0);
	check(rd, errors::file_too_short, 2, 2);

	// a piece not in the resume data is not looked at
	add_torrent_params first;
	first.have_pieces.resize(f.fs.num_pieces(), false);
	first.have_pieces.set_bit(piece_index_t{0});
	TEST_CHECK(f.st->verify_resume_data(first, {}, se));

	error_code ec;
	remove(s2, ec);
	check(rd, error_code(boost::system::errc::no_such_file_or_directory, generic_category()), 2, 2);

	// any other error is reported as it is
	TEST_EQUAL(::symlink("f2-s2.seg", s2.c_str()), 0);
	check(rd, error_code(boost::system::errc::too_many_symbolic_link_levels, generic_category()), 2, 2);
}

namespace {

std::vector<create_file_entry> session_files()
{
	return {{combine_path("t", "a"), 10000}, {combine_path("t", "b"), 50000}
		, {combine_path("t", "c"), 20000}};
}

template <typename T>
T const* wait_for(lt::session& ses, char const* name)
{
	return alert_cast<T>(wait_for_alert(ses, T::alert_type, name
		, pop_alerts::pop_all, seconds(10)));
}

} // anonymous namespace

TORRENT_TEST(session_writes_and_reads_segments)
{
	std::string const save_path = complete("segmented_session");
	error_code ec;
	remove_all(save_path, ec);

	lt::session ses(settings());
	add_torrent_params atp = make_torrent(session_files(), piece_size, create_torrent::v1_only);
	atp.save_path = save_path;
	atp.segment_size = segment_size;
	atp.segment_suffix = ".seg";
	torrent_handle const h = ses.add_torrent(atp);
	// add_piece() is valid once the resume data is checked
	wait_for_downloading(ses, "segmented");
	TEST_EQUAL(h.status().state, torrent_status::downloading);

	auto const& fs = atp.ti->layout();
	std::vector<char> all;
	for (piece_index_t p(0); p < fs.end_piece(); ++p)
	{
		std::vector<char> const d = generate_piece(p, fs.piece_size(p));
		all.insert(all.end(), d.begin(), d.end());
		h.add_piece(p, d.data());
	}
	TEST_CHECK(wait_for<torrent_finished_alert>(ses, "segmented"));
	TEST_CHECK(h.status().is_seeding);
	// the pieces are had before their blocks are written to the files
	h.flush_cache();
	TEST_CHECK(wait_for<cache_flushed_alert>(ses, "segmented"));

	// every segment holds its bytes of the torrent
	std::map<std::string, std::int64_t> const offsets = {
		{"f0-s0.seg", 0}, {"f1-s0.seg", 10000}, {"f1-s1.seg", 32768}
		, {"f2-s1.seg", 60000}, {"f2-s2.seg", 65536}};
	for (auto const& [name, length] : expected_segments)
	{
		std::ifstream in(combine_path(save_path, name).c_str(), std::ios::binary);
		std::vector<char> got((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
		TEST_EQUAL(std::int64_t(got.size()), length);
		TEST_CHECK(std::equal(got.begin(), got.end(), all.begin() + offsets.at(name)));
	}
	TEST_CHECK(!exists(combine_path(save_path, "t"), ec));

	h.read_piece(piece_index_t{2});
	auto const* rp = wait_for<read_piece_alert>(ses, "segmented");
	TEST_CHECK(rp && !rp->error);
	if (rp)
	{
		TEST_EQUAL(rp->size, fs.piece_size(piece_index_t{2}));
		TEST_CHECK(std::equal(rp->buffer.get(), rp->buffer.get() + rp->size
			, all.begin() + 2 * piece_size));
	}

	h.rename_file(file_index_t{1}, "renamed");
	auto const* rf = wait_for<file_rename_failed_alert>(ses, "segmented");
	TEST_CHECK(rf && rf->error == boost::system::errc::operation_not_supported);

	h.move_storage(complete("segmented_session_moved"));
	auto const* mf = wait_for<storage_moved_failed_alert>(ses, "segmented");
	TEST_CHECK(mf && mf->error == boost::system::errc::operation_not_supported);
	TEST_EQUAL(h.status(torrent_handle::query_save_path).save_path, save_path);

	ses.remove_torrent(h, session::delete_files);
	TEST_CHECK(wait_for<torrent_deleted_alert>(ses, "segmented"));
	std::size_t left = 0;
	for (aux::directory i(save_path, ec); !i.done(); i.next(ec))
		if (i.file() != "." && i.file() != "..") ++left;
	TEST_EQUAL(left, 0);
	remove_all(save_path, ec);
}

TORRENT_TEST(session_refuses_a_segment_size_off_the_piece_grid)
{
	for (std::int64_t const bad : {std::int64_t{piece_size} + 1, std::int64_t{-piece_size}})
	{
		lt::session ses(settings());
		add_torrent_params atp = make_torrent(session_files(), piece_size, create_torrent::v1_only);
		atp.save_path = complete("segmented_refused");
		atp.segment_size = bad;
		ses.add_torrent(atp);
		auto const* e = wait_for<torrent_error_alert>(ses, "segmented");
		TEST_CHECK(e && e->error == errors::invalid_segment_layout);
	}

	lt::session ses(settings());
	add_torrent_params atp = make_torrent(session_files(), piece_size, create_torrent::v1_only);
	atp.save_path = complete("segmented_refused");
	atp.segment_size = segment_size;
	atp.segment_suffix = "/../x";
	ses.add_torrent(atp);
	auto const* e = wait_for<torrent_error_alert>(ses, "segmented");
	TEST_CHECK(e && e->error == errors::invalid_segment_layout);
}
