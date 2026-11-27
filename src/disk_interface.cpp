/*

Copyright (c) 2026, Sergey Abkaryan
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "libtorrent/disk_interface.hpp"
#include "libtorrent/error_code.hpp"
#include "libtorrent/operations.hpp"

namespace libtorrent {

	void disk_interface::async_release_segment(storage_index_t
		, file_index_t const file, std::int64_t const cell
		, std::function<void(storage_error const&)> handler)
	{
		storage_error e(error_code(boost::system::errc::operation_not_supported, generic_category())
			, file, operation_t::file_remove);
		e.cell = cell;
		handler(e);
	}
}
