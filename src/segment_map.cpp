/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "libtorrent/aux_/segment_map.hpp"


namespace libtorrent::aux {

	segment_map::segment_map(file_storage const& fs, std::int64_t const segment_size)
		: m_files(&fs)
		, m_segment_size(segment_size)
	{
		TORRENT_ASSERT(valid_size(segment_size, fs.piece_length()));
	}

	bool segment_map::valid_size(std::int64_t const segment_size, int const piece_length)
	{
		if (segment_size == 0) return true;
		return segment_size > 0 && piece_length > 0 && segment_size % piece_length == 0;
	}

	bool segment_map::valid_suffix(string_view const suffix)
	{
		for (char const c : suffix)
		{
			if (c == '/' || c == '\\' || c == '\0' || c == ':') return false;
		}
		return true;
	}

	std::pair<std::int64_t, std::int64_t> segment_map::cells(file_index_t const file) const
	{
		TORRENT_ASSERT(enabled());
		std::int64_t const size = m_files->file_size(file);
		if (size == 0 || m_files->pad_file_at(file)) return {0, 0};
		std::int64_t const start = m_files->file_offset(file);
		return {start / m_segment_size, (start + size - 1) / m_segment_size + 1};
	}

	std::int64_t segment_map::segment_file_offset(file_index_t const file
		, std::int64_t const cell) const
	{
		TORRENT_ASSERT(cell >= cells(file).first && cell < cells(file).second);
		std::int64_t const start = m_files->file_offset(file);
		return std::max(start, cell * m_segment_size) - start;
	}

	std::int64_t segment_map::segment_length(file_index_t const file
		, std::int64_t const cell) const
	{
		TORRENT_ASSERT(cell >= cells(file).first && cell < cells(file).second);
		std::int64_t const file_start = m_files->file_offset(file);
		std::int64_t const file_end = file_start + m_files->file_size(file);
		std::int64_t const cell_start = cell * m_segment_size;
		std::int64_t const start = std::max(file_start, cell_start);
		std::int64_t const end = cell_start + std::min(m_segment_size, file_end - cell_start);
		return end - start;
	}

	std::pair<piece_index_t, piece_index_t> segment_map::segment_pieces(file_index_t const file
		, std::int64_t const cell) const
	{
		std::int64_t const start = m_files->file_offset(file) + segment_file_offset(file, cell);
		std::int64_t const end = start + segment_length(file, cell);
		int const piece_length = m_files->piece_length();
		return {piece_index_t(int(start / piece_length))
			, piece_index_t(int((end + piece_length - 1) / piece_length))};
	}

	std::pair<piece_index_t, piece_index_t> segment_map::cell_pieces(std::int64_t const cell) const
	{
		TORRENT_ASSERT(enabled());
		TORRENT_ASSERT(cell >= 0);
		std::int64_t const pieces_per_cell = m_segment_size / m_files->piece_length();
		std::int64_t const first = cell * pieces_per_cell;
		std::int64_t const last = std::min(first + pieces_per_cell
			, std::int64_t(static_cast<int>(m_files->end_piece()))) - 1;
		TORRENT_ASSERT(first <= last);
		return {piece_index_t(static_cast<int>(first)), piece_index_t(static_cast<int>(last))};
	}

	std::string segment_map::segment_name(file_index_t const file, std::int64_t const cell
		, string_view const suffix) const
	{
		TORRENT_ASSERT(cell >= 0);
		std::string ret = "f" + std::to_string(static_cast<int>(file))
			+ "-s" + std::to_string(cell);
		ret.append(suffix.data(), suffix.size());
		return ret;
	}
}
