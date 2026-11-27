/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"
#include "setup_transfer.hpp"
#include "settings.hpp"
#include "test_utils.hpp"

#include "libtorrent/session.hpp"
#include "libtorrent/session_params.hpp"
#include "libtorrent/torrent_handle.hpp"
#include "libtorrent/torrent_status.hpp"
#include "libtorrent/torrent_info.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/add_torrent_params.hpp"
#include "libtorrent/create_torrent.hpp"
#include "libtorrent/memory_disk_io.hpp"
#include "libtorrent/pread_disk_io.hpp"
#include "libtorrent/bencode.hpp"
#include "libtorrent/aux_/path.hpp"

// interposes pwrite(), pwritev() and pread() for this binary: include it
// from this file only
#include "write_gate.hpp"

#include <fstream>
#include <unistd.h>
#include <functional>
#include <map>
#include <set>
#include <thread>
#include <vector>

using namespace lt;
using result = disk_piece_verified_alert::result_t;

namespace {

int const piece_size = 0x4000;
int const num_pieces = 13;

using disk_io_ctor = std::function<std::unique_ptr<disk_interface>(
	io_context&, settings_interface const&, counters&)>;

disk_io_ctor pread_backend() { return pread_disk_io_constructor; }
disk_io_ctor memory_backend()
{
	return memory_disk_io_constructor(std::make_shared<memory_storage_pool>());
}

// pieces stay in the pool's memory
disk_io_ctor memory_ram_backend()
{
	auto pool = std::make_shared<memory_storage_pool>();
	pool->set_default_policy(memory_policy::memory);
	pool->set_limit(std::int64_t(64) * 1024 * 1024);
	return memory_disk_io_constructor(pool);
}

lt::session make_session(disk_io_ctor const& ctor, bool const listen = false)
{
	settings_pack sett = settings();
	if (listen)
	{
		sett.set_str(settings_pack::listen_interfaces, test_listen_interface());
		sett.set_bool(settings_pack::enable_outgoing_utp, false);
		sett.set_bool(settings_pack::enable_incoming_utp, false);
		sett.set_bool(settings_pack::close_redundant_connections, true);
	}
	session_params sp(sett);
	sp.disk_io_constructor = ctor;
	return lt::session(std::move(sp));
}

std::string file_of(std::string const& dir) { return combine_path(dir, "temporary"); }

// a torrent whose file is written to ``dir``, added as complete with every
// piece unverified
add_torrent_params written_torrent(std::string const& dir, create_flags_t const flags = {})
{
	error_code ec;
	remove_all(dir, ec);
	create_directory(dir, ec);
	std::ofstream f(file_of(dir).c_str(), std::ios_base::trunc | std::ios_base::binary);
	add_torrent_params atp = ::create_torrent(&f, "temporary", piece_size, num_pieces, false, flags);
	f.close();
	atp.save_path = dir;
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	atp.have_pieces.resize(num_pieces, true);
	atp.unverified_pieces.resize(num_pieces, true);
	return atp;
}

void corrupt(std::string const& dir, int const piece)
{
	std::fstream f(file_of(dir).c_str(), std::ios_base::in | std::ios_base::out | std::ios_base::binary);
	f.seekp(std::streamoff(piece) * piece_size + 100);
	f.write("corrupt", 7);
}

template <typename T>
T const* wait_for(lt::session& ses, char const* name, int const seconds_ = 10)
{
	return alert_cast<T>(wait_for_alert(ses, T::alert_type, name
		, pop_alerts::pop_all, seconds(seconds_)));
}

// whether verify() popped a torrent_finished_alert
bool finished_seen = false;

// verifies the pieces and returns each one's result
std::map<int, result> verify(lt::session& ses, torrent_handle const& h, std::vector<int> const& pieces)
{
	for (int const p : pieces) h.verify_disk_piece(piece_index_t{p}, std::uint64_t(1000 + p), 7);
	std::map<int, result> ret;
	auto const end = clock_type::now() + seconds(20);
	while (ret.size() < pieces.size() && clock_type::now() < end)
	{
		ses.wait_for_alert(milliseconds(100));
		std::vector<alert*> alerts;
		ses.pop_alerts(&alerts);
		for (alert* a : alerts)
		{
			if (alert_cast<torrent_finished_alert>(a)) finished_seen = true;
			auto const* v = alert_cast<disk_piece_verified_alert>(a);
			if (!v) continue;
			int const p = static_cast<int>(v->piece_index);
			TEST_EQUAL(v->request_id, std::uint64_t(1000 + p));
			TEST_EQUAL(v->epoch, 7);
			ret[p] = v->result;
			std::printf("verified piece %d: result %d %s\n", p, int(v->result)
				, v->error.message().c_str());
		}
	}
	TEST_EQUAL(ret.size(), pieces.size());
	return ret;
}

std::vector<int> all_pieces()
{
	std::vector<int> ret;
	for (int i = 0; i < num_pieces; ++i) ret.push_back(i);
	return ret;
}

bool posted_within(lt::session& ses, int const type, milliseconds const t)
{
	return wait_for_alert(ses, type, "", pop_alerts::pop_all, t) != nullptr;
}

void unverified_complete_torrent_is_not_finished(disk_io_ctor const& ctor)
{
	lt::session ses = make_session(ctor);
	add_torrent_params const atp = written_torrent(complete("unverified_held"));
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	torrent_status const st = h.status();
	TEST_CHECK(!st.is_finished);
	TEST_CHECK(!st.is_seeding);
	TEST_EQUAL(st.state, torrent_status::downloading);
	TEST_CHECK(!posted_within(ses, torrent_finished_alert::alert_type, milliseconds(1500)));

	h.read_piece(piece_index_t{3});
	auto const* rp = wait_for<read_piece_alert>(ses, "ses");
	TEST_CHECK(rp && rp->error == errors::piece_not_verified);

	// the picker is kept: a piece can be forgotten
	TEST_EQUAL(h.forget_piece(piece_index_t{5}), 0);
}

void verified_pieces_finish_the_torrent(disk_io_ctor const& ctor)
{
	lt::session ses = make_session(ctor);
	add_torrent_params const atp = written_torrent(complete("unverified_finish"));
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	// two requests for one piece share its job and get one answer each
	h.verify_disk_piece(piece_index_t{0}, 1, 1);
	h.verify_disk_piece(piece_index_t{0}, 2, 2);
	std::set<std::uint64_t> ids;
	auto const end = clock_type::now() + seconds(10);
	while (ids.size() < 2 && clock_type::now() < end)
	{
		ses.wait_for_alert(milliseconds(100));
		std::vector<alert*> alerts;
		ses.pop_alerts(&alerts);
		for (alert* a : alerts)
		{
			auto const* v = alert_cast<disk_piece_verified_alert>(a);
			if (!v) continue;
			TEST_CHECK(v->result == result::verified);
			TEST_EQUAL(v->epoch, v->request_id);
			ids.insert(v->request_id);
		}
	}
	TEST_CHECK(ids == (std::set<std::uint64_t>{1, 2}));
	TEST_CHECK(!h.status().is_finished);

	h.read_piece(piece_index_t{0});
	auto const* rp = wait_for<read_piece_alert>(ses, "ses");
	TEST_CHECK(rp && !rp->error);

	std::vector<int> rest = all_pieces();
	rest.erase(rest.begin());
	finished_seen = false;
	for (auto const& [p, r] : verify(ses, h, rest))
	{
		TEST_CHECK(r == result::verified);
		if (r != result::verified) std::printf("piece %d: %d\n", p, int(r));
	}
	TEST_CHECK(finished_seen || wait_for<torrent_finished_alert>(ses, "ses"));
	TEST_CHECK(h.status().is_seeding);
}

void verify_results(disk_io_ctor const& ctor, create_flags_t const flags = {})
{
	std::string const dir = complete("unverified_results");
	lt::session ses = make_session(ctor);
	add_torrent_params const atp = written_torrent(dir, flags);
	corrupt(dir, 1);
	torrent_handle h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	// the file ends inside piece 9
	TEST_EQUAL(::truncate(file_of(dir).c_str(), off_t(9) * piece_size + 10), 0);

	auto const r = verify(ses, h, {0, 1, 9, 11});
	TEST_CHECK(r.at(0) == result::verified);
	TEST_CHECK(r.at(1) == result::mismatch);
	TEST_CHECK(r.at(9) == result::missing_or_short);
	TEST_CHECK(r.at(11) == result::missing_or_short);
	TEST_CHECK(!h.status().is_finished);

	// no such piece
	for (int const bad : {-1, num_pieces})
	{
		h.verify_disk_piece(piece_index_t{bad}, 1, 1);
		auto const* v = wait_for<disk_piece_verified_alert>(ses, "ses");
		TEST_CHECK(v && v->result == result::io_error && v->error == errors::invalid_piece_index);
	}

	// added again, so that no handle to the old file is open
	auto readd = [&]
	{
		ses.remove_torrent(h);
		wait_for_alert(ses, torrent_removed_alert::alert_type, "ses");
		return ses.add_torrent(atp);
	};

	// the file is gone
	error_code ec;
	remove(file_of(dir), ec);
	h = readd();
	auto const gone = verify(ses, h, {2});
	TEST_CHECK(gone.at(2) == result::missing_or_short);

	// a directory in its place
	h = readd();
	create_directory(file_of(dir), ec);
	auto const dir_result = verify(ses, h, {3});
	TEST_CHECK(dir_result.at(3) == result::io_error);
}

// the copy of a piece the disk I/O holds is not the piece in the file
void copy_in_memory_is_not_trusted(disk_io_ctor const& ctor, bool const wait_flushed
	, create_flags_t const flags = {})
{
	std::string const dir = complete("unverified_ram");
	error_code ec;
	remove_all(dir, ec);
	lt::session ses = make_session(ctor);
	add_torrent_params atp = ::create_torrent(nullptr, "temporary", piece_size, num_pieces, false, flags);
	atp.save_path = dir;
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	std::vector<char> piece(static_cast<std::size_t>(piece_size), 0);
	for (int i = 0; i < piece_size; ++i) piece[std::size_t(i)] = char((i % 26) + 'A');
	for (int p = 0; p < num_pieces; ++p) h.add_piece(piece_index_t{p}, piece.data());
	TEST_CHECK(wait_for<torrent_finished_alert>(ses, "ses"));
	if (wait_flushed)
	{
		auto const end = clock_type::now() + seconds(10);
		while (h.status(torrent_handle::query_flushed_pieces).flushed_pieces.count() < num_pieces
			&& clock_type::now() < end)
			std::this_thread::sleep_for(milliseconds(50));
	}

	// a piece the disk I/O may still hold, right in the file
	auto const good = verify(ses, h, {3});
	TEST_CHECK(good.at(3) == result::verified);

	// the file holds other bytes than those added, at least for piece 4
	{
		std::fstream f(file_of(dir).c_str(), std::ios_base::in | std::ios_base::out | std::ios_base::binary);
		if (!f)
		{
			create_directory(dir, ec);
			f.open(file_of(dir).c_str(), std::ios_base::out | std::ios_base::binary);
		}
		f.seekp(std::streamoff(4) * piece_size);
		std::vector<char> junk(std::size_t(piece_size), 'z');
		f.write(junk.data(), std::streamsize(junk.size()));
	}
	auto const r = verify(ses, h, {4});
	TEST_CHECK(r.at(4) == result::mismatch);
}

// v2 hashes: verified with the piece layer, unverified_hash_metadata without
void v2_hashes(disk_io_ctor const& ctor)
{
	{
		lt::session ses = make_session(ctor);
		add_torrent_params const atp = written_torrent(complete("unverified_v2"), create_torrent::v2_only);
		torrent_handle const h = ses.add_torrent(atp);
		wait_for_downloading(ses, "ses");
		auto const r = verify(ses, h, {0, 12});
		TEST_CHECK(r.at(0) == result::verified);
		TEST_CHECK(r.at(12) == result::verified);
	}
	{
		std::string const dir = complete("unverified_v2_bad");
		lt::session ses = make_session(ctor);
		add_torrent_params const atp = written_torrent(dir, create_torrent::v2_only);
		corrupt(dir, 6);
		torrent_handle const h = ses.add_torrent(atp);
		wait_for_downloading(ses, "ses");
		auto const r = verify(ses, h, {6});
		TEST_CHECK(r.at(6) == result::mismatch);
	}
	{
		lt::session ses = make_session(ctor);
		add_torrent_params atp = written_torrent(complete("unverified_v2_nolayers"), create_torrent::v2_only);
		// the info dictionary alone, without the piece layers
		auto const info = atp.ti->info_section();
		std::vector<char> buf{'d', '4', ':', 'i', 'n', 'f', 'o'};
		buf.insert(buf.end(), info.begin(), info.end());
		buf.push_back('e');
		atp.merkle_trees.clear();
		atp.merkle_tree_mask.clear();
		atp.verified_leaf_hashes.clear();
		atp.ti = std::make_shared<torrent_info>(buf, from_span);
		torrent_handle const h = ses.add_torrent(atp);
		wait_for_downloading(ses, "ses");
		auto const r = verify(ses, h, {2});
		TEST_CHECK(r.at(2) == result::unverified_hash_metadata);
	}
	// a hybrid torrent without its piece layers stands on the v1 hashes
	for (bool const bad : {false, true})
	{
		std::string const dir = complete("unverified_hybrid_nolayers");
		lt::session ses = make_session(ctor);
		add_torrent_params atp = written_torrent(dir);
		if (bad) corrupt(dir, 2);
		auto const info = atp.ti->info_section();
		std::vector<char> buf{'d', '4', ':', 'i', 'n', 'f', 'o'};
		buf.insert(buf.end(), info.begin(), info.end());
		buf.push_back('e');
		atp.merkle_trees.clear();
		atp.merkle_tree_mask.clear();
		atp.verified_leaf_hashes.clear();
		atp.ti = std::make_shared<torrent_info>(buf, from_span);
		TEST_CHECK(atp.ti->info_hashes().has_v1() && atp.ti->info_hashes().has_v2());
		torrent_handle const h = ses.add_torrent(atp);
		wait_for_downloading(ses, "ses");
		auto const r = verify(ses, h, {2});
		TEST_CHECK(r.at(2) == (bad ? result::mismatch : result::verified));
	}
}

#if defined TORRENT_LINUX
// a piece hashed and held by the disk I/O, whose writes to the file are held:
// the file does not have it yet
void held_copy_is_not_the_file(disk_io_ctor const& ctor, create_flags_t const flags = {})
{
	std::string const dir = complete("unverified_held_writes");
	error_code ec;
	remove_all(dir, ec);
	settings_pack sett = settings();
	sett.set_int(settings_pack::aio_threads, 4);
	session_params sp(sett);
	sp.disk_io_constructor = ctor;
	lt::session ses(std::move(sp));
	add_torrent_params atp = ::create_torrent(nullptr, "temporary", piece_size, num_pieces, false, flags);
	atp.save_path = dir;
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	set_hold_writes(true);
	std::vector<char> piece(static_cast<std::size_t>(piece_size), 0);
	for (int i = 0; i < piece_size; ++i) piece[std::size_t(i)] = char((i % 26) + 'A');
	h.add_piece(piece_index_t{4}, piece.data());
	bool passed = false;
	auto const end = clock_type::now() + seconds(10);
	while (!passed && clock_type::now() < end)
	{
		ses.wait_for_alert(milliseconds(100));
		std::vector<alert*> alerts;
		ses.pop_alerts(&alerts);
		for (alert* a : alerts)
			if (auto const* pf = alert_cast<piece_finished_alert>(a))
				passed = passed || pf->piece_index == piece_index_t{4};
	}
	TEST_CHECK(passed);

	// the file is short or holds zeros where the piece goes
	auto const r = verify(ses, h, {4});
	TEST_CHECK(r.at(4) == result::missing_or_short || r.at(4) == result::mismatch);
	set_hold_writes(false);
}

// a forget while the piece is read makes the answer stale
void forget_while_verifying_is_stale(disk_io_ctor const& ctor)
{
	lt::session ses = make_session(ctor);
	add_torrent_params const atp = written_torrent(complete("unverified_stale"));
	torrent_handle h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	set_hold_reads(true, false);
	h.verify_disk_piece(piece_index_t{2}, 5, 9);
	{
		std::unique_lock<std::mutex> l(gate_mutex);
		TEST_CHECK(gate_cv.wait_for(l, std::chrono::seconds(10), [] { return reads_waiting_before > 0; }));
	}
	TEST_EQUAL(h.forget_piece(piece_index_t{2}), 0);
	set_hold_reads(false, false);
	auto const* v = wait_for<disk_piece_verified_alert>(ses, "ses");
	TEST_CHECK(v && v->result == result::stale);
	TEST_CHECK(v && v->request_id == 5 && v->epoch == 9);

	// so does closing the handle
	set_hold_reads(true, false);
	h.verify_disk_piece(piece_index_t{3}, 6, 9);
	{
		std::unique_lock<std::mutex> l(gate_mutex);
		TEST_CHECK(gate_cv.wait_for(l, std::chrono::seconds(10), [] { return reads_waiting_before > 0; }));
	}
	ses.remove_torrent(h);
	set_hold_reads(false, false);
	v = wait_for<disk_piece_verified_alert>(ses, "ses");
	TEST_CHECK(v && v->result == result::stale);
}

// a request made after forget_piece() does not share the job started
// before it, and is not answered stale
void request_after_forget_is_answered(disk_io_ctor const& ctor)
{
	lt::session ses = make_session(ctor);
	add_torrent_params const atp = written_torrent(complete("unverified_after_forget"));
	torrent_handle h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");

	set_hold_reads(true, false);
	h.verify_disk_piece(piece_index_t{2}, 5, 9);
	{
		std::unique_lock<std::mutex> l(gate_mutex);
		TEST_CHECK(gate_cv.wait_for(l, std::chrono::seconds(10), [] { return reads_waiting_before > 0; }));
	}
	TEST_EQUAL(h.forget_piece(piece_index_t{2}), 0);
	h.verify_disk_piece(piece_index_t{2}, 6, 10);
	set_hold_reads(false, false);
	std::map<std::uint64_t, result> got;
	auto const end = clock_type::now() + seconds(10);
	while (got.size() < 2 && clock_type::now() < end)
	{
		ses.wait_for_alert(milliseconds(100));
		std::vector<alert*> alerts;
		ses.pop_alerts(&alerts);
		for (alert* a : alerts)
			if (auto const* v = alert_cast<disk_piece_verified_alert>(a)) got[v->request_id] = v->result;
	}
	TEST_CHECK(got.count(5) && got[5] == result::stale);
	TEST_CHECK(got.count(6) && got[6] == result::verified);
}
#endif

} // anonymous namespace

TORRENT_TEST(unverified_complete_torrent_is_not_finished_pread)
{ unverified_complete_torrent_is_not_finished(pread_backend()); }
TORRENT_TEST(unverified_complete_torrent_is_not_finished_memory)
{ unverified_complete_torrent_is_not_finished(memory_backend()); }

TORRENT_TEST(verified_pieces_finish_the_torrent_pread)
{ verified_pieces_finish_the_torrent(pread_backend()); }
TORRENT_TEST(verified_pieces_finish_the_torrent_memory)
{ verified_pieces_finish_the_torrent(memory_backend()); }

TORRENT_TEST(verify_results_pread) { verify_results(pread_backend()); }
TORRENT_TEST(verify_results_memory) { verify_results(memory_backend()); }
TORRENT_TEST(verify_results_pread_v1) { verify_results(pread_backend(), create_torrent::v1_only); }
TORRENT_TEST(verify_results_memory_v1) { verify_results(memory_backend(), create_torrent::v1_only); }

TORRENT_TEST(copy_in_memory_is_not_trusted_pread) { copy_in_memory_is_not_trusted(pread_backend(), true); }
TORRENT_TEST(copy_in_memory_is_not_trusted_memory) { copy_in_memory_is_not_trusted(memory_backend(), false); }
TORRENT_TEST(copy_in_memory_is_not_trusted_pread_v1)
{ copy_in_memory_is_not_trusted(pread_backend(), true, create_torrent::v1_only); }
TORRENT_TEST(copy_in_memory_is_not_trusted_memory_v1)
{ copy_in_memory_is_not_trusted(memory_backend(), false, create_torrent::v1_only); }

TORRENT_TEST(v2_hashes_pread) { v2_hashes(pread_backend()); }
TORRENT_TEST(v2_hashes_memory) { v2_hashes(memory_backend()); }

#if defined TORRENT_LINUX
TORRENT_TEST(held_copy_is_not_the_file_pread) { held_copy_is_not_the_file(pread_backend()); }
TORRENT_TEST(held_copy_is_not_the_file_memory) { held_copy_is_not_the_file(memory_ram_backend()); }
TORRENT_TEST(held_copy_is_not_the_file_pread_v1)
{ held_copy_is_not_the_file(pread_backend(), create_torrent::v1_only); }
TORRENT_TEST(held_copy_is_not_the_file_memory_v1)
{ held_copy_is_not_the_file(memory_ram_backend(), create_torrent::v1_only); }
TORRENT_TEST(request_after_forget_is_answered_pread) { request_after_forget_is_answered(pread_backend()); }
TORRENT_TEST(request_after_forget_is_answered_memory) { request_after_forget_is_answered(memory_backend()); }
TORRENT_TEST(forget_while_verifying_is_stale_pread) { forget_while_verifying_is_stale(pread_backend()); }
TORRENT_TEST(forget_while_verifying_is_stale_memory) { forget_while_verifying_is_stale(memory_backend()); }
#endif

// resume data rejected without a full check: its pieces are not had, and
// the unverified set does not keep them once they are downloaded
TORRENT_TEST(rejected_resume_drops_the_unverified_pieces)
{
	std::string const dir = complete("unverified_rejected_resume");
	add_torrent_params const atp = written_torrent(dir);
	std::vector<char> bytes(std::size_t(piece_size) * num_pieces);
	{
		std::ifstream f(file_of(dir).c_str(), std::ios_base::binary);
		f.read(bytes.data(), std::streamsize(bytes.size()));
	}
	error_code ec;
	remove(file_of(dir), ec);

	settings_pack sett = settings();
	sett.set_bool(settings_pack::no_recheck_incomplete_resume, true);
	session_params sp(sett);
	sp.disk_io_constructor = pread_backend();
	lt::session ses(std::move(sp));
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");
	TEST_EQUAL(h.status().num_pieces, 0);
	for (int p = 0; p < num_pieces; ++p)
		h.add_piece(piece_index_t{p}, bytes.data() + std::size_t(p) * piece_size);
	TEST_CHECK(wait_for<torrent_finished_alert>(ses, "ses"));
	h.read_piece(piece_index_t{3});
	auto const* rp = wait_for<read_piece_alert>(ses, "ses");
	TEST_CHECK(rp && !rp->error);
}

// without metadata there is nothing to check
TORRENT_TEST(verify_without_metadata)
{
	lt::session ses = make_session(pread_backend());
	add_torrent_params const written = written_torrent(complete("unverified_magnet"));
	add_torrent_params atp;
	atp.info_hashes = written.ti->info_hashes();
	atp.save_path = written.save_path;
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);
	torrent_handle const h = ses.add_torrent(atp);
	h.verify_disk_piece(piece_index_t{0}, 3, 4);
	auto const* v = wait_for<disk_piece_verified_alert>(ses, "ses");
	TEST_CHECK(v && v->result == result::io_error && v->error == errors::no_metadata);
}

TORRENT_TEST(seed_mode_with_unverified_pieces_is_refused)
{
	lt::session ses = make_session(pread_backend());
	add_torrent_params atp = written_torrent(complete("unverified_seed_mode"));
	atp.flags |= torrent_flags::seed_mode;
	error_code ec;
	ses.add_torrent(atp, ec);
	TEST_CHECK(ec == errors::invalid_unverified_pieces);
}

// a complete torrent whose one piece is wrong on disk, and one seed
TORRENT_TEST(mismatch_is_downloaded_again_from_the_same_seed)
{
	std::string const seed_dir = complete("unverified_swarm_seed");
	std::string const dir = complete("unverified_swarm");

	lt::session seed = make_session(pread_backend(), true);
	add_torrent_params seed_atp = written_torrent(seed_dir);
	seed_atp.unverified_pieces.clear();
	seed_atp.have_pieces.clear();
	seed_atp.flags |= torrent_flags::seed_mode;
	torrent_handle const sh = seed.add_torrent(seed_atp);
	wait_for_seeding(seed, "seed");

	lt::session ses = make_session(pread_backend(), true);
	add_torrent_params atp = written_torrent(dir);
	corrupt(dir, 4);
	torrent_handle const h = ses.add_torrent(atp);
	wait_for_downloading(ses, "ses");
	h.connect_peer(tcp::endpoint(make_address("127.0.0.1"), seed.listen_port()));

	// connected, and the connection stays: neither side is upload-only
	auto const* pc = wait_for<peer_connect_alert>(ses, "ses");
	TEST_CHECK(pc);
	bool disconnected = false;
	bool finished_early = false;
	auto watch = [&](milliseconds const t)
	{
		auto const end = clock_type::now() + t;
		while (clock_type::now() < end)
		{
			ses.wait_for_alert(milliseconds(50));
			std::vector<alert*> alerts;
			ses.pop_alerts(&alerts);
			for (alert* a : alerts)
			{
				if (alert_cast<peer_disconnected_alert>(a)) disconnected = true;
				if (alert_cast<torrent_finished_alert>(a)) finished_early = true;
			}
		}
	};
	watch(milliseconds(2000));
	TEST_CHECK(!disconnected);
	TEST_CHECK(!finished_early);
	TEST_EQUAL(h.status().num_peers, 1);

	finished_seen = false;
	auto const r = verify(ses, h, all_pieces());
	TEST_CHECK(!finished_seen);
	for (auto const& [p, res] : r)
		TEST_CHECK(res == (p == 4 ? result::mismatch : result::verified));
	TEST_CHECK(!h.status().is_finished);

	TEST_EQUAL(h.forget_piece(piece_index_t{4}), 0);
	auto const* fin = wait_for<torrent_finished_alert>(ses, "ses", 20);
	TEST_CHECK(fin);
	TEST_CHECK(h.status().is_seeding);

	h.read_piece(piece_index_t{4});
	auto const* rp = wait_for<read_piece_alert>(ses, "ses");
	TEST_CHECK(rp && !rp->error);
	if (rp && !rp->error)
	{
		bool same = true;
		for (int i = 0; i < rp->size; ++i)
			if (rp->buffer[i] != char((i % 26) + 'A')) same = false;
		TEST_CHECK(same);
	}
	TORRENT_UNUSED(sh);
}
