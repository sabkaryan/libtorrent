/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#ifndef TORRENT_SEGMENT_MAP_HPP_INCLUDED
#define TORRENT_SEGMENT_MAP_HPP_INCLUDED

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>

#include "libtorrent/config.hpp"
#include "libtorrent/units.hpp"
#include "libtorrent/string_view.hpp"
#include "libtorrent/file_storage.hpp"
#include "libtorrent/assert.hpp"

namespace libtorrent::aux {

	// a run of bytes of one file that lies within one segment
	struct segment_part
	{
		std::int64_t cell;

		// the offset of the run within the segment file
		std::int64_t segment_offset;

		std::int64_t length;
	};

	// Maps the files of a torrent onto segment files. The byte space of the
	// whole torrent is cut into cells of ``segment_size`` bytes, counted from
	// the start of the torrent, not from the start of each file. A segment is
	// the non-empty intersection of one cell with one file, stored as a file
	// of its own. Pad files and empty files have no segments.
	struct TORRENT_EXTRA_EXPORT segment_map
	{
		segment_map() = default;
		segment_map(file_storage const& fs, std::int64_t segment_size);

		// whether ``segment_size`` is 0 (whole files) or a positive multiple
		// of ``piece_length``
		static bool valid_size(std::int64_t segment_size, int piece_length);

		// whether ``suffix`` can end a file name without naming another
		// directory
		static bool valid_suffix(string_view suffix);

		bool enabled() const { return m_segment_size > 0; }
		std::int64_t segment_size() const { return m_segment_size; }

		// the cells [first, last) ``file`` has segments in. Empty for pad
		// files and empty files
		std::pair<std::int64_t, std::int64_t> cells(file_index_t file) const;

		// the offset of the segment's first byte within ``file``
		std::int64_t segment_file_offset(file_index_t file, std::int64_t cell) const;

		// the number of bytes of ``file`` in ``cell``
		std::int64_t segment_length(file_index_t file, std::int64_t cell) const;

		// the pieces [first, end) with bytes in the segment of ``file`` in
		// ``cell``
		std::pair<piece_index_t, piece_index_t> segment_pieces(file_index_t file
			, std::int64_t cell) const;

		// the first and the last piece with bytes in ``cell``
		std::pair<piece_index_t, piece_index_t> cell_pieces(std::int64_t cell) const;

		// the file name of the segment, relative to the save path
		std::string segment_name(file_index_t file, std::int64_t cell, string_view suffix) const;

		// calls ``f(segment_part const&)`` for each part of the ``len`` bytes of
		// ``file`` starting at ``file_offset``, in order, until ``f`` returns
		// false
		template <typename Fun>
		void for_each_part(file_index_t const file, std::int64_t const file_offset
			, std::int64_t const len, Fun f) const
		{
			TORRENT_ASSERT(enabled());
			TORRENT_ASSERT(file_offset >= 0);
			TORRENT_ASSERT(len >= 0);
			TORRENT_ASSERT(file_offset + len <= m_files->file_size(file));
			TORRENT_ASSERT(!m_files->pad_file_at(file));
			std::int64_t const file_start = m_files->file_offset(file);
			std::int64_t pos = file_start + file_offset;
			std::int64_t const end = pos + len;
			while (pos < end)
			{
				std::int64_t const cell = pos / m_segment_size;
				std::int64_t const segment_start = std::max(file_start, cell * m_segment_size);
				std::int64_t const n = std::min(end - pos, m_segment_size - pos % m_segment_size);
				if (!f(segment_part{cell, pos - segment_start, n})) return;
				pos += n;
			}
		}

	private:
		file_storage const* m_files = nullptr;
		std::int64_t m_segment_size = 0;
	};
}

#endif
