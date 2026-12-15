/*

Copyright (c) 2021, Arvid Norberg
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include <algorithm>
#include <array>
#include <functional>
#include <limits>
#include <string>
#include <vector>

#include "libtorrent/session.hpp"
#include "libtorrent/session_params.hpp"
#include "libtorrent/torrent_handle.hpp"
#include "libtorrent/settings_pack.hpp"
#include "libtorrent/alert_types.hpp"
#include "libtorrent/disabled_disk_io.hpp"
#include "libtorrent/aux_/random.hpp"
#include "libtorrent/aux_/has_block.hpp"
#include "libtorrent/aux_/peer_connection.hpp"
#include "libtorrent/aux_/torrent.hpp"
#include "libtorrent/aux_/torrent_peer.hpp"
#include "libtorrent/torrent_flags.hpp"
#include "libtorrent/create_torrent.hpp"
#include "libtorrent/load_torrent.hpp"
#include "libtorrent/torrent_info.hpp"
#include "libtorrent/bencode.hpp"
#include "settings.hpp"
#include "setup_swarm.hpp"
#include "disk_io.hpp"
#include "fake_peer.hpp"
#include "utils.hpp"
#include "test_utils.hpp"
#include "setup_transfer.hpp"
#include "create_torrent.hpp"
#include "simulator/simulator.hpp"
#include "simulator/utils.hpp"
#include "simulator/queue.hpp"

// a dummy SHA-1 hash: `fill` repeated to fill all 20 bytes
lt::sha1_hash dummy_sha1(char const fill = 'a')
{
	return lt::sha1_hash(std::string(20, fill).c_str());
}

// a dummy SHA-256 hash: `fill` repeated to fill all 32 bytes
lt::sha256_hash dummy_sha256(char const fill = 'a')
{
	return lt::sha256_hash(std::string(32, fill).c_str());
}

// Shared core for every test in this file: creates a session, adds
// `params` to it, connects a single fake_peer presenting `connect_ih` in
// its handshake, invokes peer_fun(fake_peer&) once the connection is up,
// and forwards every subsequent alert to test(alert const*). `connect_ih`
// is independent of what's in `params` so callers can exercise a
// mismatched or not-yet-resolved info-hash (e.g. a magnet add).
template <typename PeerFun, typename TestFun>
void run_fake_peer_session(lt::add_torrent_params params,
	lt::sha1_hash const& connect_ih,
	PeerFun&& peer_fun,
	TestFun&& test)
{
	sim::default_config cfg;
	sim::simulation sim{cfg};
	auto ios = std::make_unique<sim::asio::io_context>(sim, lt::make_address_v4("50.0.0.1"));
	lt::session_proxy zombie;

	lt::session_params sp;
	sp.settings = settings();
	sp.settings.set_int(lt::settings_pack::alert_mask, lt::alert_category::all & ~lt::alert_category::stats);
	if (!(params.flags & lt::torrent_flags::seed_mode))
		sp.disk_io_constructor = lt::disabled_disk_io_constructor;

	// create session
	std::shared_ptr<lt::session> ses = std::make_shared<lt::session>(sp, *ios);

	auto peer = std::make_unique<fake_peer>(sim, "60.0.0.1");

	params.flags &= ~lt::torrent_flags::auto_managed;
	params.flags &= ~lt::torrent_flags::paused;
	ses->async_add_torrent(std::move(params));

	bool connected = false;
	print_alerts(*ses, [&](lt::session&, lt::alert const* a) {
		if (!connected && lt::alert_cast<lt::add_torrent_alert>(a))
		{
			connected = true;
			peer->connect_to(ep("50.0.0.1", 6881), connect_ih);
			peer_fun(*peer.get());
		}
		if (connected)
			test(a);
	});

	// set up a timer to fire later, to shut down
	sim::timer t2(sim, lt::seconds(700)
		, [&](boost::system::error_code const&)
	{
		// shut down
		zombie = ses->abort();
		ses.reset();
	});

	sim.run();
}

// a torrent with valid metadata from the start (the common case: most
// protocol edge cases don't care how the torrent got its metadata)
template <typename PeerFun, typename TestFun>
void test_peer(lt::torrent_flags_t const flags, PeerFun&& peer_fun, TestFun&& test)
{
	lt::add_torrent_params params = (flags & lt::torrent_flags::seed_mode)
		? ::create_torrent(0, true)
		: ::create_torrent(0, false);
	int const num_pieces = params.ti->num_pieces();
	lt::sha1_hash const info_hash = params.ti->info_hash();
	params.flags |= flags;

	run_fake_peer_session(
		std::move(params), info_hash, [&](fake_peer& p) { peer_fun(p, num_pieces); }, test);
}

// a torrent added as a magnet (info-hash only, no metadata); peer_fun is
// responsible for delivering matching metadata via BEP 9 first, if the
// case needs the torrent to actually acquire it. Useful for edge cases
// around the acquire-metadata transition (torrent::set_metadata()),
// which a torrent that already has valid metadata never exercises.
template <typename PeerFun, typename TestFun>
void test_peer_magnet(lt::info_hash_t const& hashes, PeerFun&& peer_fun, TestFun&& test)
{
	lt::add_torrent_params params;
	params.info_hashes = hashes;
	params.save_path = ".";

	run_fake_peer_session(std::move(params), hashes.get_best(), peer_fun, test);
}

struct peer_errors
{
	void operator()(lt::alert const* a)
	{
		auto* pe = lt::alert_cast<lt::peer_error_alert>(a);
		if (!pe) return;
		alerts.push_back(pe->error);
	}

	std::vector<lt::error_code> alerts;
};

struct peer_disconnects
{
	void operator()(lt::alert const* a)
	{
		// when we're expecting an orderly disconnect, make sure we don't also
		// get a peer-error.
		TEST_CHECK(lt::alert_cast<lt::peer_error_alert>(a) == nullptr);

		auto* pd = lt::alert_cast<lt::peer_disconnected_alert>(a);
		if (!pd) return;
		alerts.push_back(pd->error);
	}

	std::vector<lt::error_code> alerts;
};

struct invalid_requests
{
	void operator()(lt::alert const* a)
	{
		// we don't expect a peer error
		TEST_CHECK(lt::alert_cast<lt::peer_error_alert>(a) == nullptr);

		auto* ir = lt::alert_cast<lt::invalid_request_alert>(a);
		if (!ir) return;
		alerts.push_back(ir->request);
	}

	std::vector<lt::peer_request> alerts;
};

using vec = std::vector<lt::error_code>;
using reqs = std::vector<lt::peer_request>;

TORRENT_TEST(alternate_have_all_have_none)
{
	peer_disconnects d;
	test_peer({}, [](fake_peer& p, int)
		{
			p.send_have_all();
			p.send_have_none();
			p.send_have_all();
			p.send_have_none();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::timed_out_inactivity});
}

TORRENT_TEST(alternate_have_all_have_none_seed)
{
	peer_disconnects d;
	test_peer(lt::torrent_flags::seed_mode, [](fake_peer& p, int)
		{
			p.send_have_all();
			p.send_have_none();
			p.send_have_all();
			p.send_have_none();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::upload_upload_connection});
}

TORRENT_TEST(bitfield_and_have_none)
{
	peer_disconnects d;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces, false);
			bitfield[lt::aux::random(num_pieces)] = true;
			p.send_bitfield(bitfield);
			p.send_have_none();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::timed_out_inactivity});
}

TORRENT_TEST(bitfield_and_have_all)
{
	peer_disconnects d;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces, false);
			bitfield[lt::aux::random(num_pieces)] = true;
			p.send_bitfield(bitfield);
			p.send_have_all();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::timed_out_inactivity});
}

TORRENT_TEST(full_bitfield_and_have_all)
{
	peer_disconnects d;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces, true);
			p.send_bitfield(bitfield);
			p.send_have_all();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::timed_out_inactivity});
}

TORRENT_TEST(full_bitfield_and_have_none)
{
	peer_disconnects d;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces, true);
			p.send_bitfield(bitfield);
			p.send_have_none();
		}
		, d);
	TEST_CHECK(d.alerts == vec{lt::errors::timed_out_inactivity});
}

TORRENT_TEST(invalid_request)
{
	invalid_requests e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			p.send_interested();
			p.send_request(1_piece, 0);
		}
		, e);
	TEST_CHECK((e.alerts == reqs{lt::peer_request{1_piece, 0, lt::default_block_size}}));
}

TORRENT_TEST(large_message)
{
	peer_errors e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			p.send_large_message();
		}
		, e);
	TEST_CHECK(e.alerts == vec{lt::errors::packet_too_large});
}

TORRENT_TEST(have_all_invalid_msg)
{
	peer_errors e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			p.send_have_all();
			p.send_invalid_message();
		}
		, e);
	TEST_CHECK(e.alerts == vec{lt::errors::invalid_message});
}

TORRENT_TEST(invalid_message)
{
	peer_errors e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			p.send_invalid_message();
		}
		, e);
	TEST_CHECK(e.alerts == vec{lt::errors::invalid_message});
}

TORRENT_TEST(short_bitfield)
{
	peer_errors e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces - 1, true);
			p.send_bitfield(bitfield);
		}
		, e);
	TEST_CHECK(e.alerts == vec{lt::errors::invalid_bitfield_size});
}

TORRENT_TEST(long_bitfield)
{
	peer_errors e;
	test_peer({}, [](fake_peer& p, int const num_pieces)
		{
			std::vector<bool> bitfield(num_pieces + 9, true);
			p.send_bitfield(bitfield);
		}
		, e);
	TEST_CHECK(e.alerts == vec{lt::errors::invalid_bitfield_size});
}

// verify that a peer_disconnected_alert is posted even when the connection
// is torn down before being associated with a torrent (i.e. before the
// handshake completes successfully). Here the peer sends an info-hash that
// doesn't match any torrent in the session.
TORRENT_TEST(disconnect_unknown_info_hash)
{
	peer_disconnects d;
	run_fake_peer_session(::create_torrent(0, false), dummy_sha1('0'), [](fake_peer&) {}, d);
	TEST_CHECK(d.alerts == vec{lt::errors::invalid_info_hash});
}

// A peer's claims made during the BT handshake, in particular the
// v2-upgrade bit (reserved byte 7, bit 0x10), don't necessarily match what
// the torrent's metadata turns out to describe. A magnet link's info-hash
// alone doesn't establish whether the metadata will describe a hybrid
// (v1 + v2) torrent, so such a claim is recorded speculatively (see
// bt_peer_connection.cpp's handshake handling and torrent::set_metadata()
// in src/torrent.cpp) and must be corrected once metadata resolves the
// question, or v2 hash-exchange code (hash_picker,
// torrent::get_hashes()/add_hashes()) can be reached for a torrent with no
// per-file merkle trees at all.

struct built_torrent
{
	lt::info_hash_t hashes;
	std::vector<char> metadata; // raw bencoded info-dict, for set_metadata()
};

// a single-file, single-piece torrent, either v1-only or genuinely hybrid
built_torrent build_torrent(bool const hybrid)
{
	std::vector<lt::create_file_entry> fs;
	fs.emplace_back("test-torrent/file.txt", 16 * 1024);
	lt::create_torrent t(std::move(fs), 16 * 1024);

	for (lt::piece_index_t i : t.piece_range())
		t.set_hash(i, dummy_sha1());

	if (hybrid)
	{
		for (lt::file_index_t const f : t.file_range())
			for (lt::piece_index_t::diff_type i : t.file_piece_range(f))
				t.set_hash2(f, i, dummy_sha256());
	}

	std::vector<char> buf;
	lt::bencode(std::back_inserter(buf), t.generate());
	lt::add_torrent_params const atp = lt::load_torrent_buffer(buf);

	built_torrent ret;
	ret.hashes = atp.ti->info_hashes();
	auto const info = atp.ti->info_section();
	ret.metadata.assign(info.begin(), info.end());
	return ret;
}

// BEP 78 hash_request / hashes / hash_reject payload: a 32-byte file root
// followed by 4 big-endian int32 fields (base, index, count,
// proof_layers). The content doesn't matter for these cases, since the
// checks under test run before any of it is parsed.
std::vector<char> hash_msg_payload() { return std::vector<char>(32 + 4 * 4, '\0'); }

// reserved bytes advertising BEP 10 (extended protocol) plus the
// v2-upgrade bit (byte 7, bit 0x10)
std::array<char, 8> const v2_claim_reserved{0, 0, 0, 0, 0, 0x10, 0, 0x10};
// reserved bytes advertising only BEP 10 (extended protocol)
std::array<char, 8> const no_v2_claim_reserved{0, 0, 0, 0, 0, 0x10, 0, 0};

// runs one edge case: what torrent the peer connects to, what it claims and
// sends, and what libtorrent is expected to do about it. New cases can be
// added here without adding new plumbing.
void run_metadata_edge_case(bool const hybrid_torrent,
	std::array<char, 8> const& reserved,
	int const follow_up_msg // -1 = none, else a raw BT message type (e.g. 21/22/23)
	,
	bool const expect_metadata,
	bool const expect_peer_error)
{
	built_torrent const bt = build_torrent(hybrid_torrent);
	// did the torrent acquire metadata, and was that accompanied by a peer
	// error (e.g. the peer got disconnected once metadata resolved a claim
	// it made in the handshake to be false)?
	bool metadata_received = false;
	bool peer_error = false;
	test_peer_magnet(
		bt.hashes,
		[&](fake_peer& p) {
			p.set_reserved_bits(reserved);

			// d1:md11:ut_metadatai2ee13:metadata_sizei<N>ee
			std::string const extended_handshake = "d1:md11:ut_metadatai2ee13:metadata_sizei"
				+ std::to_string(bt.metadata.size()) + "ee";
			p.send_extended(0, extended_handshake);

			// d8:msg_typei1e5:piecei0e10:total_sizei<N>ee<metadata>
			std::string metadata_piece = "d8:msg_typei1e5:piecei0e10:total_sizei"
				+ std::to_string(bt.metadata.size()) + "ee";
			metadata_piece.insert(metadata_piece.end(), bt.metadata.begin(), bt.metadata.end());
			p.send_extended(2, metadata_piece);

			if (follow_up_msg >= 0)
				p.send_message(std::uint8_t(follow_up_msg), hash_msg_payload());
		},
		[&](lt::alert const* a) {
			if (lt::alert_cast<lt::metadata_received_alert>(a))
				metadata_received = true;
			if (lt::alert_cast<lt::peer_error_alert>(a))
				peer_error = true;
		});

	TEST_EQUAL(metadata_received, expect_metadata);
	TEST_EQUAL(peer_error, expect_peer_error);
}

// v1-only torrent, peer falsely claims v2 support: the claim is recorded
// speculatively (see above) and must not survive metadata resolving to
// v1-only.

// maybe_send_hash_request() constructs a hash_picker for this file once
// metadata arrives; must not crash despite no known v2 hashes for a
// v1-only torrent, no crafted hash-exchange message required
TORRENT_TEST(v1_only_false_v2_claim_survives_metadata)
{
	run_metadata_edge_case(false, v2_claim_reserved, -1, true, false);
}

TORRENT_TEST(v1_only_false_v2_claim_rejects_hash_request)
{
	run_metadata_edge_case(false, v2_claim_reserved, 21, true, true);
}

TORRENT_TEST(v1_only_false_v2_claim_rejects_unsolicited_hashes)
{
	run_metadata_edge_case(false, v2_claim_reserved, 22, true, true);
}

TORRENT_TEST(v1_only_false_v2_claim_rejects_hash_reject)
{
	run_metadata_edge_case(false, v2_claim_reserved, 23, true, true);
}

// v1-only torrent, peer makes no v2 claim: hash messages are rejected for
// any peer that never claimed v2 support.

TORRENT_TEST(v1_only_honest_claim_survives_metadata)
{
	run_metadata_edge_case(false, no_v2_claim_reserved, -1, true, false);
}

TORRENT_TEST(v1_only_honest_claim_rejects_hash_request)
{
	run_metadata_edge_case(false, no_v2_claim_reserved, 21, true, true);
}

// hybrid torrent, peer honestly claims v2 support: a legitimate v2 peer on
// a torrent that actually has v2 hashes must not be penalized.

TORRENT_TEST(hybrid_honest_v2_claim_survives_metadata)
{
	run_metadata_edge_case(true, v2_claim_reserved, -1, true, false);
}

TORRENT_TEST(hybrid_honest_v2_claim_hash_request_not_rejected)
{
	// an unrecognized file-root gets a hash_reject reply, not a disconnect
	run_metadata_edge_case(true, v2_claim_reserved, 21, true, false);
}

// A peer that stops sending is snubbed. Its requests for blocks of
// time-critical pieces must all be timed out at once, even though the last
// request in its queue is in a piece with free blocks, so that another peer
// can be asked for them.
TORRENT_TEST(snub_times_out_time_critical_blocks)
{
	using namespace lt;
	using namespace lt::aux;

	sim::default_config cfg;
	sim::simulation sim{cfg};
	sim::asio::io_context ios{sim, make_address_v4("50.0.0.1")};
	lt::session_proxy zombie;

	lt::session_params sp;
	sp.settings = settings();
	sp.settings.set_int(settings_pack::alert_mask, alert_category::all & ~alert_category::stats);
	// the shortest timeout there is, used until a peer has sent any blocks
	sp.settings.set_int(settings_pack::request_timeout, 2);
	sp.disk_io_constructor = lt::disabled_disk_io_constructor;
	auto ses = std::make_shared<lt::session>(sp, ios);
	fake_peer stalled(sim, "60.0.0.1");
	fake_peer other(sim, "60.0.0.2");

	// 4 blocks per piece
	auto params = ::create_torrent(nullptr, "temp", 0x10000, 8, false);
	params.save_path = ".";
	params.flags &= ~(torrent_flags::auto_managed | torrent_flags::paused);
	auto const ih = params.ti->info_hash();

	torrent_handle h;
	auto find_peer = [&](char const* ip) -> peer_connection* {
		auto const tor = h.native_handle();
		for (auto i = tor->begin(); i != tor->end(); ++i)
			if ((*i)->remote().address() == make_address_v4(ip))
				return *i;
		return nullptr;
	};

	bool snubbed = false;
	print_alerts(*ses, [&](lt::session&, lt::alert const* a) {
		if (auto const* at = alert_cast<add_torrent_alert>(a))
		{
			h = at->handle;
			// Both peers keep us choked for now, so the pickers do not request
			// anything by themselves.
			stalled.connect_to(ep("50.0.0.1", 6881), ih);
			stalled.send_have_all();
			other.connect_to(ep("50.0.0.1", 6881), ih);
			std::vector<bool> pieces(8, false);
			pieces[0] = true;
			other.send_bitfield(pieces);
		}
		if (alert_cast<peer_snubbed_alert>(a) && !snubbed)
		{
			snubbed = true;
			auto* p = find_peer("60.0.0.1");
			TEST_CHECK(p != nullptr);
			if (!p)
				return;
			auto const& dq = p->download_queue();
			TEST_EQUAL(int(dq.size()), 4);
			for (auto const& b : dq)
			{
				bool const critical = b.block.piece_index != piece_index_t(1);
				TEST_EQUAL(bool(b.timed_out), critical);
			}
		}
	});
	ses->async_add_torrent(std::move(params));

	sim::timer t1(sim, seconds(1), [&](error_code const&) {
		auto const tor = h.native_handle();
		tor->set_piece_deadline(piece_index_t(0), 0, {});
		tor->set_piece_deadline(piece_index_t(2), 0, {});
	});

	sim::timer t2(sim, milliseconds(1500), [&](error_code const&) {
		auto* p = find_peer("60.0.0.1");
		TEST_CHECK(p != nullptr);
		if (!p)
			return;
		// requests like the regular piece picker makes them; the last one is
		// in a piece with free blocks
		TEST_CHECK(p->add_request(piece_block(piece_index_t(0), 0)));
		TEST_CHECK(p->add_request(piece_block(piece_index_t(0), 1)));
		TEST_CHECK(p->add_request(piece_block(piece_index_t(2), 0)));
		TEST_CHECK(p->add_request(piece_block(piece_index_t(1), 0)));
		p->send_block_requests();
	});

	// the other peer has only the time-critical piece 0, and unchokes us
	// after the stalled peer has been snubbed
	sim::timer t3(sim, milliseconds(5500), [&](error_code const&) {
		TEST_CHECK(snubbed);
		other.send_message(1);
		other.flush_send_buffer();
	});

	bool checked = false;
	sim::timer t4(sim, milliseconds(8500), [&](error_code const&) {
		auto* p = find_peer("60.0.0.2");
		TEST_CHECK(p != nullptr);
		if (!p)
			return;
		auto requested = [p](int const block) {
			piece_block const b(piece_index_t(0), block);
			auto const& dq = p->download_queue();
			auto const& rq = p->request_queue();
			return std::find_if(dq.begin(), dq.end(), has_block(b)) != dq.end()
				|| std::find_if(rq.begin(), rq.end(), has_block(b)) != rq.end();
		};
		// the blocks the stalled peer was holding are requested from this one
		TEST_CHECK(requested(0));
		TEST_CHECK(requested(1));
		checked = true;
	});

	sim::timer t5(sim, seconds(9), [&](error_code const&) {
		zombie = ses->abort();
		ses.reset();
	});
	sim.run();
	TEST_CHECK(checked);
}

// Sending a time-critical request moves its bytes between two queues. This
// must not change its estimated completion time when the rate is unchanged.
TORRENT_TEST(download_queue_time)
{
	using namespace lt;
	using namespace lt::aux;

	sim::default_config cfg;
	sim::simulation sim{cfg};
	sim::asio::io_context ios{sim, make_address_v4("50.0.0.1")};
	lt::session_proxy zombie;

	lt::session_params sp;
	sp.settings = settings();
	sp.disk_io_constructor = lt::disabled_disk_io_constructor;
	auto ses = std::make_shared<lt::session>(sp, ios);
	fake_peer peer(sim, "60.0.0.1");

	auto params = ::create_torrent(0, false);
	params.flags &= ~(torrent_flags::auto_managed | torrent_flags::paused);
	auto const ih = params.ti->info_hash();
	torrent_handle h;
	print_alerts(*ses, [&](lt::session&, lt::alert const* a) {
		if (auto const* at = alert_cast<add_torrent_alert>(a))
		{
			h = at->handle;
			peer.connect_to(ep("50.0.0.1", 6881), ih);
			// Keep the peer choked so the regular picker does not interfere.
			peer.send_have_all();
		}
	});
	ses->async_add_torrent(std::move(params));

	bool checked = false;
	sim::timer t1(sim, seconds(1), [&](error_code const&) {
		auto const tor = h.native_handle();
		TEST_EQUAL(tor->num_peers(), 1);
		if (tor->num_peers() != 1)
			return;
		auto* p = *tor->begin();
		TEST_CHECK(p->request_queue().empty());
		TEST_CHECK(p->download_queue().empty());

		// No payload has arrived, so the estimate uses the 50 B/s floor.
		TEST_EQUAL(total_milliseconds(p->download_queue_time()), 0);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0x4000)), 327680);
		// Converting bytes to milliseconds must not overflow a 32-bit int.
		TEST_EQUAL(total_milliseconds(p->download_queue_time(std::numeric_limits<int>::max())),
			42949672940LL);

		TEST_CHECK(
			p->add_request(piece_block(piece_index_t(0), 0), peer_connection::time_critical));
		TEST_EQUAL(total_milliseconds(p->download_queue_time()), 327680);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0x4000)), 655360);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0, true)), 327680);
		p->send_block_requests();
	});

	sim::timer t2(sim, milliseconds(1500), [&](error_code const&) {
		auto const tor = h.native_handle();
		TEST_EQUAL(tor->num_peers(), 1);
		if (tor->num_peers() != 1)
			return;
		auto* p = *tor->begin();
		TEST_CHECK(p->request_queue().empty());
		TEST_EQUAL(p->outstanding_bytes(), 0x4000);
		TEST_EQUAL(total_milliseconds(p->download_queue_time()), 327680);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0x4000)), 655360);
		// Once sent, the urgent request no longer counts for the time-critical cut-off.
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0, true)), 0);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0x4000, true)), 327680);

		// Also cover a mixture of sent requests, queued urgent requests and
		// an extra block. Unsent ordinary requests do not delay urgent ones.
		TEST_CHECK(
			p->add_request(piece_block(piece_index_t(1), 0), peer_connection::time_critical));
		TEST_CHECK(p->add_request(piece_block(piece_index_t(2), 0)));
		TEST_EQUAL(total_milliseconds(p->download_queue_time()), 655360);
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0x4000)), 983040);
		// Only the urgent request not yet sent, not the sent one nor the ordinary one.
		TEST_EQUAL(total_milliseconds(p->download_queue_time(0, true)), 327680);
		checked = true;
	});

	sim::timer t3(sim, seconds(2), [&](error_code const&) {
		zombie = ses->abort();
		ses.reset();
	});
	sim.run();
	TEST_CHECK(checked);
}

#if !defined TORRENT_DISABLE_EXTENSIONS
namespace {

enum class cancel_reply { none, tail, prompt, stalled, late_reject, late_piece };

void test_cancel_timeout(int const count, cancel_reply const reply)
{
	using namespace lt;
	using namespace lt::aux;

	struct local_network : dsl_config
	{
		local_network() : dsl_config(100000, 10000000, milliseconds(1)) {}
		sim::route channel_route(lt::address, lt::address) override { return {}; }
	} cfg;
	bool const tail = reply == cancel_reply::tail;
	bool const prompt = reply == cancel_reply::prompt;
	bool const stalled = reply == cancel_reply::stalled;
	int const cancelled = stalled ? 0 : tail ? 1 : count;
	constexpr int prompt_pieces = 397;
	int const initial_pieces = tail ? count - 1 : prompt ? prompt_pieces : 0;
	sim::simulation sim{cfg};
	sim::asio::io_context ios{sim, make_address_v4("50.0.0.1")};
	lt::session_proxy zombie;
	lt::session_params sp;
	sp.settings = settings();
	sp.settings.set_str(settings_pack::listen_interfaces, "50.0.0.1:6881");
	sp.settings.set_int(settings_pack::request_timeout, 2);
	sp.settings.set_int(settings_pack::piece_timeout, 20);
	sp.settings.set_int(settings_pack::peer_timeout, 120);
	sp.settings.set_int(settings_pack::max_out_request_queue, count);
	sp.settings.set_int(settings_pack::alert_queue_size, 30000);
	test_disk disk;
	disk.seek_time = milliseconds(0);
	sp.disk_io_constructor = disk;
	auto ses = std::make_shared<lt::session>(sp, ios);
	fake_peer peer(sim, "60.0.0.1");

	auto params = create_test_torrent(0x4000, tail ? count : count + 5, lt::create_torrent::v1_only);
	params.save_path = ".";
	params.flags &= ~(torrent_flags::auto_managed | torrent_flags::paused);
	params.flags |= torrent_flags::sequential_download;
	auto const ih = params.ti->info_hash();
	int const num_pieces = params.ti->num_pieces();
	torrent_handle h;
	int finished = 0;
	int cancels = 0;
	int pex = 0;
	bool snubbed = false;
	print_alerts(*ses, [&](lt::session&, lt::alert const* a) {
		if (auto const* at = alert_cast<add_torrent_alert>(a))
		{
			h = at->handle;
			peer.set_reserved_bits({0, 0, 0, 0, 0, 0x10, 0, 4});
			peer.connect_to(ep("50.0.0.1", 6881), ih);
			peer.send_extended(0, std::string("d1:md6:ut_pexi1ee4:reqqi500ee"));
			if (count == 1)
			{
				std::vector<bool> pieces(num_pieces, false);
				pieces[0] = true;
				peer.send_bitfield(pieces);
			}
			else peer.send_have_all();
		}
		if (alert_cast<piece_finished_alert>(a)) ++finished;
		if (alert_cast<peer_snubbed_alert>(a)) snubbed = true;
#ifndef TORRENT_DISABLE_LOGGING
		if (auto const* l = alert_cast<peer_log_alert>(a))
		{
			if (l->event_type == peer_log_alert::cancel) ++cancels;
			if (l->event_type == peer_log_alert::pex) ++pex;
		}
#endif
	});
	ses->async_add_torrent(std::move(params));

	auto connection = [&]() -> peer_connection* {
		auto const tor = h.native_handle();
		if (!tor || tor->num_peers() != 1) return nullptr;
		return *tor->begin();
	};
	auto queued_bytes = [&](peer_connection const& p) {
		auto const tor = h.native_handle();
		int bytes = 0;
		for (auto const& b : p.download_queue()) bytes += tor->to_req(b.block).length;
		return bytes;
	};
	auto respond = [&](piece_index_t const piece, bool const reject) {
		std::vector<char> payload(reject ? 12 : 8 + 0x4000);
		char* out = payload.data();
		write_int32(int(piece), out);
		write_int32(0, out);
		if (reject) write_int32(0x4000, out);
		else generate_block(out, {piece, 0, 0x4000}, 0, 0x4000, 0);
		peer.send_message(reject ? 16 : 7, payload);
	};

	// Queue the whole batch before unchoking so the picker can't race us.
	sim::timer request(sim, seconds(1), [&](error_code const&) {
		auto* p = connection();
		TEST_CHECK(p);
		if (!p) return;
		for (int i = 0; i < count; ++i)
			TEST_CHECK(p->add_request(piece_block(piece_index_t(i), 0), peer_connection::time_critical));
		p->send_block_requests();
		peer.send_message(1);
		peer.flush_send_buffer();
	});
	sim::timer cancel(sim, milliseconds(1250), [&](error_code const&) {
		auto* p = connection();
		if (!p) return;
		TEST_EQUAL(int(p->download_queue().size()), count);
		for (int i = 0; i < cancelled; ++i)
			p->cancel_request(piece_block(piece_index_t(i), 0), true);
	});
	sim::timer answer(sim, milliseconds(1500), [&](error_code const&) {
		auto* p = connection();
		if (!p) return;
		TEST_EQUAL(int(p->download_queue().size()), count);
		TEST_EQUAL(std::count_if(p->download_queue().begin(), p->download_queue().end()
			, [](pending_block const& b) { return b.not_wanted; }), cancelled);
		if (!prompt && !tail) return;
		for (int i = tail ? 1 : 0; i < count; ++i) respond(piece_index_t(i), prompt && i >= prompt_pieces);
		peer.flush_send_buffer();
	});

	auto const retry_time = milliseconds(prompt ? 3000 : tail ? 5000 : 4100);
	sim::timer retry(sim, retry_time, [&](error_code const&) {
		auto* p = connection();
		TEST_CHECK(p);
		if (!p) return;
		auto const& q = p->download_queue();
		TEST_EQUAL(p->outstanding_bytes(), queued_bytes(*p));
		TEST_EQUAL(finished, initial_pieces);
		if (stalled) return;
		TEST_CHECK(!snubbed);
		TEST_CHECK(!q.empty());
		TEST_CHECK(std::none_of(q.begin(), q.end(), [](pending_block const& b) { return b.not_wanted; }));
		if (q.empty() || q.front().not_wanted) return;
		if (count == 1 || tail) TEST_EQUAL(int(q.front().block.piece_index), 0);
		if (reply == cancel_reply::late_reject) respond(piece_index_t(0), true);
		respond(q.front().block.piece_index, false);
		if (reply == cancel_reply::late_piece) respond(piece_index_t(0), false);
		peer.flush_send_buffer();
	});

	// Keep a blocked connection alive well beyond peer_timeout.
	auto keep_alive = [&](error_code const&) {
		if (!ses || !connection()) return;
		peer.send_extended(1, std::string("d7:dropped6:abcdefe"));
		peer.flush_send_buffer();
	};
	sim::timer one(sim, seconds(70), keep_alive);
	sim::timer two(sim, seconds(160), keep_alive);
	sim::timer three(sim, seconds(250), keep_alive);
	auto stop = [&] {
		auto* p = connection();
		TEST_CHECK(p);
		if (p)
		{
			peer_info info;
			p->get_peer_info(info);
			bool const is_snubbed = bool(info.flags & peer_info::snubbed);
			std::printf("batch %d finished %d snubbed %d queue %d target %d bytes %d cancels %d pex %d\n"
				, count, finished, int(is_snubbed), int(p->download_queue().size())
				, p->desired_queue_size(), p->outstanding_bytes(), cancels, pex);
			TEST_EQUAL(is_snubbed, stalled);
			TEST_EQUAL(p->outstanding_bytes(), queued_bytes(*p));
		}
#ifndef TORRENT_DISABLE_LOGGING
		TEST_EQUAL(cancels, cancelled);
		if (stalled) TEST_EQUAL(pex, 3);
#endif
		TEST_EQUAL(finished, initial_pieces + (stalled ? 0 : 1));
		zombie = ses->abort();
		peer.close();
		ses.reset();
	};
	sim::timer check(sim, retry_time + milliseconds(500), [&](error_code const&) {
		if (finished > initial_pieces) stop();
	});
	sim::timer timeout(sim, seconds(300), [&](error_code const&) {
		if (ses) stop();
	});
	sim.run();
}

enum class timeout_case { mixed, partial, request_buffered, cancel_buffered, recent, pause, parole };

void test_cancel_guard(timeout_case const mode)
{
	using namespace lt;
	using namespace lt::aux;
	using tc = timeout_case;
	bool const mixed = mode == tc::mixed;
	bool const pause = mode == tc::pause;
	bool const pending = mode == tc::cancel_buffered;
	bool const recent = mode == tc::recent;
	int const count = mixed ? 2 : 1;

	sim::default_config cfg;
	sim::simulation sim{cfg};
	sim::asio::io_context ios{sim, make_address_v4("50.0.0.1")};
	session_proxy zombie;
	session_params sp;
	sp.settings = settings();
	sp.settings.set_str(settings_pack::listen_interfaces, "50.0.0.1:6881");
	sp.settings.set_int(settings_pack::request_timeout, 2);
	sp.settings.set_int(settings_pack::peer_timeout, pause ? 5 : 120);
	sp.settings.set_int(settings_pack::max_out_request_queue, count);
	sp.disk_io_constructor = test_disk{};
	auto ses = std::make_shared<lt::session>(sp, ios);
	fake_peer peer(sim, "60.0.0.1");
	auto params = create_test_torrent(0x4000, 6, lt::create_torrent::v1_only);
	params.save_path = ".";
	params.flags &= ~(torrent_flags::auto_managed | torrent_flags::paused);
	auto const ih = params.ti->info_hash();
	torrent_handle h;
	bool disconnected = false;
	bool snubbed = false;
	bool finished = false;
#ifndef TORRENT_DISABLE_LOGGING
	int requests = 0;
#endif
	print_alerts(*ses, [&](lt::session&, lt::alert const* a) {
		if (auto const* at = alert_cast<add_torrent_alert>(a))
		{
			h = at->handle;
			peer.set_reserved_bits({0, 0, 0, 0, 0, 0x10, 0, 4});
			peer.connect_to(ep("50.0.0.1", 6881), ih);
			peer.send_have_all();
		}
		if (auto const* d = alert_cast<peer_disconnected_alert>(a))
		{
			disconnected = true;
			TEST_CHECK(pause && d->error == errors::torrent_paused);
		}
		if (alert_cast<peer_snubbed_alert>(a)) snubbed = true;
		if (alert_cast<piece_finished_alert>(a)) finished = true;
		TEST_CHECK(!alert_cast<unwanted_block_alert>(a));
#ifndef TORRENT_DISABLE_LOGGING
		if (auto const* l = alert_cast<peer_log_alert>(a))
		{
			if (l->event_type == peer_log_alert::request) ++requests;
			if (pause) TEST_CHECK(l->event_type != peer_log_alert::keepalive);
		}
#endif
	});
	ses->async_add_torrent(std::move(params));
	auto connection = [&]() -> peer_connection* {
		auto const tor = h.native_handle();
		if (!tor || tor->num_peers() != 1) return nullptr;
		return *tor->begin();
	};
	std::unique_ptr<cork> hold;
	sim::timer request(sim, seconds(1), [&](error_code const&) {
		auto* p = connection();
		TEST_CHECK(p);
		if (!p) return;
		if (mode == tc::request_buffered) hold = std::make_unique<cork>(*p);
		for (int i = 0; i < count; ++i)
			TEST_CHECK(p->add_request(piece_block(piece_index_t(i), 0), peer_connection::time_critical));
		p->send_block_requests();
		peer.send_message(1);
		peer.flush_send_buffer();
	});
	sim::timer cancel(sim, milliseconds(recent ? 3450 : 1250), [&](error_code const&) {
		auto* p = connection();
		TEST_CHECK(p);
		if (!p) return;
		TEST_EQUAL(int(p->download_queue().size()), count);
		if (pending) hold = std::make_unique<cork>(*p);
		p->cancel_request(piece_block(piece_index_t(0), 0), true);
		if (pause) h.pause(torrent_handle::graceful_pause);
		if (mode == tc::partial)
		{
			peer.send_partial_piece(0x4000, 512);
			peer.flush_send_buffer();
		}
		if (mode == tc::parole)
		{
			p->max_out_request_queue(2);
			p->peer_info_struct()->on_parole = true;
			TEST_CHECK(p->add_request(piece_block(piece_index_t(1), 0), peer_connection::time_critical));
			peer.send_message(0);
			peer.flush_send_buffer();
		}
	});
	sim::timer inspect(sim, milliseconds(recent ? 3650 : 4100), [&](error_code const&) {
		auto* p = connection();
		TEST_EQUAL(disconnected, pause);
#ifndef TORRENT_DISABLE_LOGGING
		TEST_EQUAL(requests, count);
#endif
		TEST_EQUAL(snubbed, !pause && !pending && !recent);
		if (pause) { TEST_CHECK(!p); return; }
		TEST_CHECK(p);
		if (!p) return;
		auto const& q = p->download_queue();
		TEST_EQUAL(int(q.size()), count);
		TEST_CHECK(!q.empty() && q.front().not_wanted);
		if (mixed) TEST_CHECK(!q.empty() && !q.back().not_wanted);
		TEST_EQUAL(p->outstanding_bytes(), count * 0x4000 - (mode == tc::partial ? 512 : 0));
		if (mode == tc::parole)
		{
			TEST_CHECK(p->has_peer_choked());
			TEST_EQUAL(p->request_queue().size(), 1);
		}
		if (hold)
		{
			TEST_CHECK(p->send_buffer_size() >= 17);
			if (!q.empty()) TEST_EQUAL(q.front().send_buffer_offset == pending_block::not_in_buffer, pending);
			hold.reset();
		}
		if (recent)
		{
			std::vector<char> payload(8 + 0x4000);
			generate_block(payload.data() + 8, {piece_index_t(0), 0, 0x4000}, 0, 0x4000, 0);
			peer.send_message(7, payload);
			peer.flush_send_buffer();
		}
	});
	sim::timer after_write(sim, milliseconds(4800), [&](error_code const&) {
		if (!pending) return;
		auto* p = connection();
		TEST_CHECK(p && !p->download_queue().empty() && p->download_queue().front().not_wanted);
	});
	sim::timer stop(sim, milliseconds(pending ? 6900 : 4900), [&](error_code const&) {
		if (pending)
		{
			auto* p = connection();
			TEST_CHECK(p && !p->download_queue().empty() && !p->download_queue().front().not_wanted);
			TEST_CHECK(!snubbed);
		}
		if (recent) TEST_CHECK(finished);
		zombie = ses->abort();
		peer.close();
		ses.reset();
	});
	sim.run();
}

}

TORRENT_TEST(fast_cancel_mixed) { test_cancel_guard(timeout_case::mixed); }
TORRENT_TEST(fast_cancel_partial) { test_cancel_guard(timeout_case::partial); }
TORRENT_TEST(fast_cancel_pending_request) { test_cancel_guard(timeout_case::request_buffered); }
TORRENT_TEST(fast_cancel_pending_cancel) { test_cancel_guard(timeout_case::cancel_buffered); }
TORRENT_TEST(fast_cancel_recent) { test_cancel_guard(timeout_case::recent); }
TORRENT_TEST(fast_cancel_pause) { test_cancel_guard(timeout_case::pause); }
TORRENT_TEST(fast_cancel_parole) { test_cancel_guard(timeout_case::parole); }
TORRENT_TEST(fast_cancel_no_reply) { test_cancel_timeout(1, cancel_reply::none); }
TORRENT_TEST(fast_cancel_tail) { test_cancel_timeout(17, cancel_reply::tail); }
TORRENT_TEST(fast_stalled) { test_cancel_timeout(1, cancel_reply::stalled); }
TORRENT_TEST(fast_cancel_batch) { test_cancel_timeout(500, cancel_reply::none); }
TORRENT_TEST(fast_cancel_prompt) { test_cancel_timeout(500, cancel_reply::prompt); }
TORRENT_TEST(fast_cancel_late_reject) { test_cancel_timeout(1, cancel_reply::late_reject); }
TORRENT_TEST(fast_cancel_late_piece) { test_cancel_timeout(1, cancel_reply::late_piece); }
#endif
