/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "test.hpp"
#include "settings.hpp"
#include "setup_transfer.hpp"

#include "libtorrent/session.hpp"
#include "libtorrent/session_params.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/create_torrent.hpp"
#include "libtorrent/torrent_info.hpp"
#include "libtorrent/torrent_status.hpp"
#include "libtorrent/memory_disk_io.hpp"
#include "libtorrent/pread_disk_io.hpp"
#include "libtorrent/aux_/path.hpp"

#include <unistd.h>

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

using namespace lt;

namespace {

// pieces of 16 kiB, cells of two pieces. The files are cut by the cells at
// absolute offsets 32768 and 65536:
//   f0-s0: [0, 10000)       piece 0
//   f1-s0: [10000, 32768)   pieces 0, 1
//   f1-s1: [32768, 60000)   pieces 2, 3
//   f2-s1: [60000, 65536)   piece 3
//   f2-s2: [65536, 80000)   piece 4
int const piece_size = 0x4000;
std::int64_t const segment_size = 2 * piece_size;

std::vector<create_file_entry> files()
{
	return {{combine_path("t", "a"), 10000}, {combine_path("t", "b"), 50000}
		, {combine_path("t", "c"), 20000}};
}

template <typename T>
T const* wait_for(lt::session& ses, int const seconds_ = 10)
{
	return alert_cast<T>(wait_for_alert(ses, T::alert_type, "ses"
		, pop_alerts::pop_all, seconds(seconds_)));
}

// the torrent, its segments written to ``dir``
add_torrent_params write_segments(std::string const& dir, create_flags_t const flags)
{
	error_code ec;
	remove_all(dir, ec);
	add_torrent_params atp = make_torrent(files(), piece_size, flags);
	atp.save_path = dir;
	atp.segment_size = segment_size;
	atp.segment_suffix = ".seg";
	atp.flags &= ~(torrent_flags::paused | torrent_flags::auto_managed);

	lt::session ses(settings());
	torrent_handle const h = ses.add_torrent(atp);
	// add_piece() is valid once the resume data is checked
	wait_for_downloading(ses, "ses");
	TEST_EQUAL(h.status().state, torrent_status::downloading);
	auto const& fs = atp.ti->layout();
	for (piece_index_t p(0); p < fs.end_piece(); ++p)
	{
		std::vector<char> d = generate_piece(p, fs.piece_size(p));
		for (auto const& slice : fs.map_block(p, 0, fs.piece_size(p)))
		{
			if (!fs.pad_file_at(slice.file_index)) continue;
			auto const start = fs.file_offset(slice.file_index) + slice.offset
				- std::int64_t(static_cast<int>(p)) * piece_size;
			std::fill(d.begin() + start, d.begin() + start + slice.size, '\0');
		}
		h.add_piece(p, d.data());
	}
	TEST_CHECK(wait_for<torrent_finished_alert>(ses));
	h.flush_cache();
	TEST_CHECK(wait_for<cache_flushed_alert>(ses));
	ses.remove_torrent(h);
	TEST_CHECK(wait_for<torrent_removed_alert>(ses));
	return atp;
}

struct run_result
{
	bool mismatch = false;
	file_index_t file{-1};
	std::int64_t cell = -2;
	error_code error;
	bool file_error = false;
	bool checking_files = false;
	bool finished = false;
	torrent_status::state_t state{};
	bool paused = false;
	bool auto_managed = true;
	bool errored = false;
	int pieces = -1;
	// the resume data pieces the memory pool still has "in file"
	int memory_in_file = -1;
};

using disk_io_ctor = std::function<std::unique_ptr<disk_interface>(
	io_context&, settings_interface const&, counters&)>;

// adds the torrent with every piece in ``have`` as resume data, and watches it
run_result add_with_resume(add_torrent_params atp, std::vector<int> const& have
	, bool const memory, bool const no_recheck = false)
{
	atp.have_pieces.resize(atp.ti->num_pieces(), false);
	for (int const p : have) atp.have_pieces.set_bit(piece_index_t{p});

	settings_pack sett = settings();
	sett.set_bool(settings_pack::no_recheck_incomplete_resume, no_recheck);
	session_params sp(sett);
	auto const pool = std::make_shared<memory_storage_pool>();
	if (memory) sp.disk_io_constructor = memory_disk_io_constructor(pool);
	else sp.disk_io_constructor = pread_disk_io_constructor;
	lt::session ses(std::move(sp));
	torrent_handle const h = ses.add_torrent(atp);

	run_result ret;
	auto const end = clock_type::now() + seconds(3);
	while (clock_type::now() < end)
	{
		ses.wait_for_alert(milliseconds(100));
		std::vector<alert*> alerts;
		ses.pop_alerts(&alerts);
		for (alert* a : alerts)
		{
			if (auto const* m = alert_cast<resume_data_mismatch_alert>(a))
			{
				TEST_CHECK(!ret.mismatch);
				ret.mismatch = true;
				ret.file = m->file;
				ret.cell = m->cell;
				ret.error = m->error;
				std::printf("%s\n", m->message().c_str());
			}
			if (alert_cast<file_error_alert>(a)) ret.file_error = true;
			if (alert_cast<torrent_finished_alert>(a)) ret.finished = true;
			if (auto const* s = alert_cast<state_changed_alert>(a))
				if (s->state == torrent_status::checking_files) ret.checking_files = true;
		}
	}
	torrent_status const st = h.status();
	ret.state = st.state;
	ret.paused = bool(st.flags & torrent_flags::paused);
	ret.auto_managed = bool(st.flags & torrent_flags::auto_managed);
	ret.errored = bool(st.errc);
	ret.pieces = st.num_pieces;
	if (memory)
	{
		add_torrent_params probe;
		probe.have_pieces.resize(atp.ti->num_pieces(), true);
		pool->filter_resume(h, probe);
		ret.memory_in_file = probe.have_pieces.count();
	}
	return ret;
}

void check_mismatch(run_result const& r, int const file, std::int64_t const cell
	, error_code const& e)
{
	TEST_CHECK(r.mismatch);
	TEST_EQUAL(r.file, file_index_t{file});
	TEST_EQUAL(r.cell, cell);
	TEST_CHECK(r.error == e);
	TEST_CHECK(!r.checking_files);
	TEST_CHECK(!r.file_error);
	TEST_CHECK(!r.finished);
	TEST_CHECK(r.paused);
	TEST_CHECK(r.state != torrent_status::checking_files);
	TEST_CHECK(r.state != torrent_status::seeding);
	// the torrent waits in checking_resume_data, its files are not checked
	TEST_EQUAL(r.state, torrent_status::checking_resume_data);
	TEST_CHECK(!r.errored);
	TEST_EQUAL(r.pieces, 0);
}

std::string seg(add_torrent_params const& atp, char const* name)
{
	return combine_path(atp.save_path, name);
}

std::vector<int> all_pieces() { return {0, 1, 2, 3, 4}; }

void present_segments_are_accepted(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_ok"), create_torrent::v1_only);
	run_result const r = add_with_resume(atp, all_pieces(), memory);
	TEST_CHECK(!r.mismatch);
	TEST_CHECK(!r.checking_files);
	TEST_CHECK(!r.file_error);
	TEST_EQUAL(r.state, torrent_status::seeding);
	if (memory) TEST_EQUAL(r.memory_in_file, 5);
}

void missing_segment_is_a_mismatch(bool const memory, bool const no_recheck)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_missing"), create_torrent::v1_only);
	error_code ec;
	remove(seg(atp, "f1-s1.seg"), ec);
	TEST_CHECK(!ec);
	run_result const r = add_with_resume(atp, all_pieces(), memory, no_recheck);
	check_mismatch(r, 1, 1, error_code(boost::system::errc::no_such_file_or_directory
		, generic_category()));
	if (memory) TEST_EQUAL(r.memory_in_file, 0);
}

void short_segment_is_a_mismatch(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_short"), create_torrent::v1_only);
	// one byte short of piece 4
	TEST_EQUAL(::truncate(seg(atp, "f2-s2.seg").c_str(), 14463), 0);
	run_result const r = add_with_resume(atp, all_pieces(), memory);
	check_mismatch(r, 2, 2, errors::file_too_short);
	if (memory) TEST_EQUAL(r.memory_in_file, 0);
}

// piece 0 is shared by files 0 and 1: either share fails it
void shared_piece_checks_both_shares(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_shared"), create_torrent::v1_only);
	// f1-s0 ends at 22768; piece 0 needs its first 6384 bytes, piece 1 all
	TEST_EQUAL(::truncate(seg(atp, "f1-s0.seg").c_str(), 6383), 0);
	run_result const r = add_with_resume(atp, {0}, memory);
	check_mismatch(r, 1, 0, errors::file_too_short);

	// only the pieces of the resume data are looked at
	run_result const later = add_with_resume(atp, {2, 3, 4}, memory);
	TEST_CHECK(!later.mismatch);
	TEST_CHECK(!later.checking_files);
}

// pad files have no segments
void pad_files_are_not_checked(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_pad"), {});
	TEST_CHECK(atp.ti->layout().pad_file_at(file_index_t{1}));
	std::vector<int> have;
	for (int i = 0; i < atp.ti->num_pieces(); ++i) have.push_back(i);
	run_result const r = add_with_resume(atp, have, memory);
	TEST_CHECK(!r.mismatch);
	TEST_CHECK(!r.checking_files);
	TEST_EQUAL(r.state, torrent_status::seeding);
}

// resume data with no piece, its bitfield as long as the torrent: no file
// is checked, even with segments on disk
void empty_inventory_is_accepted(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_empty"), create_torrent::v1_only);
	run_result const r = add_with_resume(atp, {}, memory);
	TEST_CHECK(!r.mismatch);
	TEST_CHECK(!r.checking_files);
	TEST_CHECK(!r.file_error);
	TEST_EQUAL(r.state, torrent_status::downloading);
	TEST_EQUAL(r.pieces, 0);
}

// an error other than a missing or short segment fails the check as an I/O error
void stat_error_is_a_disk_error(bool const memory)
{
	add_torrent_params const atp = write_segments(complete("seg_resume_loop"), create_torrent::v1_only);
	std::string const p = seg(atp, "f0-s0.seg");
	error_code ec;
	remove(p, ec);
	TEST_EQUAL(::symlink("f0-s0.seg", p.c_str()), 0);
	run_result const r = add_with_resume(atp, all_pieces(), memory);
	TEST_CHECK(!r.mismatch);
	TEST_CHECK(r.file_error);
	TEST_CHECK(r.errored);
	TEST_CHECK(r.paused);
	TEST_CHECK(!r.finished);
	// the torrent is in error: no piece is hashed
	TEST_EQUAL(r.pieces, 0);
}

} // anonymous namespace

TORRENT_TEST(present_segments_are_accepted_pread) { present_segments_are_accepted(false); }
TORRENT_TEST(present_segments_are_accepted_memory) { present_segments_are_accepted(true); }

TORRENT_TEST(missing_segment_is_a_mismatch_pread) { missing_segment_is_a_mismatch(false, false); }
TORRENT_TEST(missing_segment_is_a_mismatch_memory) { missing_segment_is_a_mismatch(true, false); }
TORRENT_TEST(missing_segment_is_a_mismatch_without_recheck)
{ missing_segment_is_a_mismatch(false, true); }

TORRENT_TEST(short_segment_is_a_mismatch_pread) { short_segment_is_a_mismatch(false); }
TORRENT_TEST(short_segment_is_a_mismatch_memory) { short_segment_is_a_mismatch(true); }

TORRENT_TEST(shared_piece_checks_both_shares_pread) { shared_piece_checks_both_shares(false); }
TORRENT_TEST(shared_piece_checks_both_shares_memory) { shared_piece_checks_both_shares(true); }

TORRENT_TEST(pad_files_are_not_checked_pread) { pad_files_are_not_checked(false); }
TORRENT_TEST(pad_files_are_not_checked_memory) { pad_files_are_not_checked(true); }

TORRENT_TEST(empty_inventory_is_accepted_pread) { empty_inventory_is_accepted(false); }
TORRENT_TEST(empty_inventory_is_accepted_memory) { empty_inventory_is_accepted(true); }

TORRENT_TEST(stat_error_is_a_disk_error_pread) { stat_error_is_a_disk_error(false); }
TORRENT_TEST(stat_error_is_a_disk_error_memory) { stat_error_is_a_disk_error(true); }

// an auto-managed torrent is taken out of auto management, so the queue
// does not start it again
void mismatch_leaves_auto_management(bool const memory)
{
	add_torrent_params atp = write_segments(complete("seg_resume_auto_managed"), create_torrent::v1_only);
	error_code ec;
	remove(seg(atp, "f1-s1.seg"), ec);
	atp.flags |= torrent_flags::auto_managed;
	run_result const r = add_with_resume(atp, all_pieces(), memory);
	TEST_CHECK(r.mismatch);
	TEST_CHECK(r.paused);
	TEST_CHECK(!r.auto_managed);
}

TORRENT_TEST(mismatch_leaves_auto_management_pread) { mismatch_leaves_auto_management(false); }
TORRENT_TEST(mismatch_leaves_auto_management_memory) { mismatch_leaves_auto_management(true); }
