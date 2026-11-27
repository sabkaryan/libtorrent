/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"
#include "settings.hpp"
#include "setup_transfer.hpp"
#include "test_utils.hpp"

#include "libtorrent/session.hpp"
#include "libtorrent/session_params.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/create_torrent.hpp"
#include "libtorrent/torrent_info.hpp"
#include "libtorrent/torrent_status.hpp"
#include "libtorrent/memory_disk_io.hpp"
#include "libtorrent/pread_disk_io.hpp"
#include "libtorrent/aux_/path.hpp"

#include <algorithm>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

using namespace lt;
using result = segment_released_alert::result_t;

namespace {

// pieces of 16 kiB, cells of two pieces:
//   f0-s0: [0, 10000)       piece 0
//   f1-s0: [10000, 32768)   pieces 0, 1
//   f1-s1: [32768, 60000)   pieces 2, 3
//   f2-s1: [60000, 65536)   piece 3
//   f2-s2: [65536, 80000)   piece 4
int const piece_size = 0x4000;

std::vector<create_file_entry> files()
{
	return {{combine_path("t", "a"), 10000}, {combine_path("t", "b"), 50000}
		, {combine_path("t", "c"), 20000}};
}

template <typename T>
T const* wait_for(lt::session& ses)
{
	return alert_cast<T>(wait_for_alert(ses, T::alert_type, "ses"
		, pop_alerts::pop_all, seconds(10)));
}

struct setup
{
	explicit setup(bool const memory, std::int64_t const segment_size = 2 * piece_size)
		: pool(std::make_shared<memory_storage_pool>())
	{
		save_path = complete("release_segment");
		error_code ec;
		remove_all(save_path, ec);
		session_params sp(settings());
		if (memory) sp.disk_io_constructor = memory_disk_io_constructor(pool);
		else sp.disk_io_constructor = pread_disk_io_constructor;
		ses = std::make_unique<lt::session>(std::move(sp));

		add_torrent_params atp = make_torrent(files(), piece_size, create_torrent::v1_only);
		atp.save_path = save_path;
		atp.segment_size = segment_size;
		atp.segment_suffix = ".seg";
		atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
		ti = atp.ti;
		h = ses->add_torrent(atp);
		// add_piece() is valid once the resume data is checked
		wait_for_downloading(*ses, "ses");
		TEST_EQUAL(h.status().state, torrent_status::downloading);
		// piece 0 is left out: the torrent is not a seed and keeps its picker,
		// so that pieces can be forgotten
		for (piece_index_t p(1); p < ti->end_piece(); ++p)
			h.add_piece(p, piece(p).data());
		TEST_CHECK(wait_for_pieces(4));
		h.flush_cache();
		TEST_CHECK(wait_for<cache_flushed_alert>(*ses));
	}

	bool wait_for_pieces(int const n)
	{
		auto const end = clock_type::now() + seconds(10);
		while (h.status().num_pieces != n && clock_type::now() < end)
			ses->wait_for_alert(milliseconds(50));
		return h.status().num_pieces == n;
	}

	std::vector<char> piece(piece_index_t const p) const
	{ return generate_piece(p, ti->layout().piece_size(p)); }

	segment_released_alert const* release(int const file, std::int64_t const cell, std::uint64_t const token)
	{
		h.release_segment(file_index_t{file}, cell, token);
		auto const* a = wait_for<segment_released_alert>(*ses);
		TEST_CHECK(a);
		if (!a) return nullptr;
		std::printf("%s\n", a->message().c_str());
		TEST_EQUAL(a->file, file_index_t{file});
		TEST_EQUAL(a->cell, cell);
		TEST_EQUAL(a->token, token);
		return a;
	}

	bool exists(char const* name) const
	{
		error_code ec;
		return lt::exists(combine_path(save_path, name), ec);
	}

	int open_segments_of(int const file) const
	{
		int n = 0;
		for (auto const& o : h.file_status())
			if (o.file_index == file_index_t{file}) ++n;
		return n;
	}

	std::shared_ptr<memory_storage_pool> pool;
	std::string save_path;
	std::unique_ptr<lt::session> ses;
	std::shared_ptr<torrent_info const> ti;
	torrent_handle h;
};

void release_a_forgotten_segment(bool const memory)
{
	setup s(memory);

	// pieces 2 and 3 have bytes in f1-s1
	auto const* busy = s.release(1, 1, 7);
	TEST_CHECK(busy && busy->result == result::busy);
	TEST_CHECK(s.exists("f1-s1.seg"));

	TEST_EQUAL(s.h.forget_piece(piece_index_t{2}), 0);
	auto const* still = s.release(1, 1, 8);
	TEST_CHECK(still && still->result == result::busy);

	TEST_EQUAL(s.h.forget_piece(piece_index_t{3}), 0);
	if (memory)
	{
		add_torrent_params probe;
		probe.have_pieces.resize(s.ti->num_pieces(), true);
		s.pool->filter_resume(s.h, probe);
		std::printf("in file before release: %d\n", probe.have_pieces.count());
	}
	if (!memory)
	{
		// a read of piece 1 opens f1-s0, the forget left f1-s1 open
		s.h.read_piece(piece_index_t{1});
		TEST_CHECK(wait_for<read_piece_alert>(*s.ses));
	}
	auto const* removed = s.release(1, 1, 9);
	TEST_CHECK(removed && removed->result == result::removed && !removed->error);
	TEST_CHECK(!s.exists("f1-s1.seg"));
	TEST_CHECK(s.exists("f1-s0.seg"));
	TEST_CHECK(s.exists("f2-s1.seg"));
	if (!memory) TEST_CHECK(s.open_segments_of(1) <= 1);
	if (memory)
	{
		// the pieces with bytes in the segment are not in the file
		add_torrent_params probe;
		probe.have_pieces.resize(s.ti->num_pieces(), true);
		s.pool->filter_resume(s.h, probe);
		TEST_CHECK(!probe.have_pieces.get_bit(piece_index_t{2}));
		TEST_CHECK(!probe.have_pieces.get_bit(piece_index_t{3}));
	}

	auto const* absent = s.release(1, 1, 10);
	TEST_CHECK(absent && absent->result == result::absent);
	TEST_CHECK(absent && absent->error == boost::system::errc::no_such_file_or_directory);

	// written again right after a release: a new file
	auto const piece2 = s.piece(piece_index_t{2});
	s.h.release_segment(file_index_t{1}, 1, 11);
	s.h.add_piece(piece_index_t{2}, piece2.data());
	auto const* again = wait_for<segment_released_alert>(*s.ses);
	TEST_CHECK(again && again->token == 11 && again->result == result::absent);
	s.h.flush_cache();
	TEST_CHECK(wait_for<cache_flushed_alert>(*s.ses));
	TEST_CHECK(s.exists("f1-s1.seg"));
	s.h.read_piece(piece_index_t{2});
	auto const* rp = wait_for<read_piece_alert>(*s.ses);
	TEST_CHECK(rp && !rp->error);
	if (rp && !rp->error)
		TEST_CHECK(std::equal(rp->buffer.get(), rp->buffer.get() + rp->size, piece2.begin()));
}

void release_a_written_segment_then_write(bool const memory)
{
	setup s(memory);
	TEST_EQUAL(s.h.forget_piece(piece_index_t{4}), 0);
	// f2-s2 holds piece 4 only. Released, then the piece is added at once:
	// the deletion comes first, the write makes a new file
	auto const piece4 = s.piece(piece_index_t{4});
	s.h.release_segment(file_index_t{2}, 2, 21);
	s.h.add_piece(piece_index_t{4}, piece4.data());
	auto const* r = wait_for<segment_released_alert>(*s.ses);
	TEST_CHECK(r && r->result == result::removed);
	TEST_CHECK(s.wait_for_pieces(4));
	s.h.flush_cache();
	TEST_CHECK(wait_for<cache_flushed_alert>(*s.ses));
	std::ifstream in(combine_path(s.save_path, "f2-s2.seg").c_str(), std::ios::binary);
	std::vector<char> got((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
	TEST_EQUAL(int(got.size()), 14464);
	TEST_CHECK(got.size() <= piece4.size() && std::equal(got.begin(), got.end(), piece4.begin()));
}

// a piece being downloaded from a peer keeps its segment
void downloading_piece_keeps_the_segment()
{
	setup s(false);
	TEST_EQUAL(s.h.forget_piece(piece_index_t{2}), 0);
	TEST_EQUAL(s.h.forget_piece(piece_index_t{3}), 0);

	// a seed of the whole torrent, sending slowly
	std::string const seed_path = complete("release_segment_seed");
	error_code ec;
	remove_all(seed_path, ec);
	settings_pack sett = settings();
	sett.set_str(settings_pack::listen_interfaces, test_listen_interface());
	sett.set_int(settings_pack::upload_rate_limit, 2000);
	lt::session seed(sett);
	add_torrent_params satp;
	satp.ti = std::make_shared<torrent_info>(*s.ti);
	satp.save_path = seed_path;
	satp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	torrent_handle const sh = seed.add_torrent(satp);
	wait_for_downloading(seed, "seed");
	for (piece_index_t p(0); p < s.ti->end_piece(); ++p) sh.add_piece(p, s.piece(p).data());
	wait_for_seeding(seed, "seed");

	s.h.connect_peer(tcp::endpoint(make_address("127.0.0.1"), seed.listen_port()));
	bool downloading = false;
	auto const end = clock_type::now() + seconds(20);
	while (!downloading && clock_type::now() < end)
	{
		s.ses->wait_for_alert(milliseconds(50));
		std::vector<alert*> alerts;
		s.ses->pop_alerts(&alerts);
		for (auto const& q : s.h.get_download_queue())
			if (q.piece_index == piece_index_t{2} || q.piece_index == piece_index_t{3}) downloading = true;
	}
	TEST_CHECK(downloading);
	auto const* r = s.release(1, 1, 31);
	TEST_CHECK(r && r->result == result::busy);
	TEST_CHECK(s.exists("f1-s1.seg"));
}

void invalid_calls(bool const memory)
{
	setup s(memory);
	auto const* no_cell = s.release(0, 1, 1);
	TEST_CHECK(no_cell && no_cell->result == result::error
		&& no_cell->error == boost::system::errc::invalid_argument);
	auto const* no_file = s.release(9, 0, 2);
	TEST_CHECK(no_file && no_file->result == result::error
		&& no_file->error == boost::system::errc::invalid_argument);
}

// a deletion that fails for another reason than a missing file is an error
void fails_on_a_directory(bool const memory)
{
	setup s(memory);
	TEST_EQUAL(s.h.forget_piece(piece_index_t{2}), 0);
	TEST_EQUAL(s.h.forget_piece(piece_index_t{3}), 0);
	std::string const seg = combine_path(s.save_path, "f1-s1.seg");
	error_code ec;
	remove(seg, ec);
	TEST_CHECK(!ec);
	create_directory(seg, ec);
	std::ofstream(combine_path(seg, "x").c_str()) << "x";
	auto const* r = s.release(1, 1, 41);
	TEST_CHECK(r && r->result == result::error && r->error);
	TEST_CHECK(s.exists("f1-s1.seg"));
}

} // anonymous namespace

TORRENT_TEST(release_a_forgotten_segment_pread) { release_a_forgotten_segment(false); }
TORRENT_TEST(release_a_forgotten_segment_memory) { release_a_forgotten_segment(true); }

TORRENT_TEST(release_a_written_segment_then_write_pread) { release_a_written_segment_then_write(false); }
TORRENT_TEST(release_a_written_segment_then_write_memory) { release_a_written_segment_then_write(true); }

TORRENT_TEST(downloading_piece_keeps_the_segment) { downloading_piece_keeps_the_segment(); }

TORRENT_TEST(release_segment_invalid_calls_pread) { invalid_calls(false); }
TORRENT_TEST(release_segment_invalid_calls_memory) { invalid_calls(true); }

TORRENT_TEST(release_segment_without_segments)
{
	setup s(false, 0);
	auto const* r = s.release(1, 0, 3);
	TEST_CHECK(r && r->result == result::error
		&& r->error == boost::system::errc::operation_not_supported);
}


// without metadata the answer names it
TORRENT_TEST(release_segment_without_metadata)
{
	std::string const dir = complete("release_segment_magnet");
	error_code ec;
	remove_all(dir, ec);
	lt::session ses(settings());
	add_torrent_params const full = make_torrent(files(), piece_size, create_torrent::v1_only);
	add_torrent_params atp;
	atp.info_hashes = full.ti->info_hashes();
	atp.save_path = dir;
	atp.segment_size = 2 * piece_size;
	atp.segment_suffix = ".seg";
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	torrent_handle const h = ses.add_torrent(atp);
	h.release_segment(file_index_t{1}, 1, 5);
	auto const* a = wait_for<segment_released_alert>(ses);
	TEST_CHECK(a && a->result == result::error && a->error == errors::no_metadata);
}

TORRENT_TEST(release_segment_fails_on_a_directory_pread) { fails_on_a_directory(false); }
TORRENT_TEST(release_segment_fails_on_a_directory_memory) { fails_on_a_directory(true); }
