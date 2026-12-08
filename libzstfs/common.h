// common.h
//
// Shared utility helpers used across the library and daemon.

#pragma once

#include <chrono>
#include <string>
#include <vector>

namespace zstfs {

// Segmented performance timer.
//
// Construct starts the timer. Each mark(name) records the elapsed time since
// the previous mark (or construction) as a named segment.
class PerfTimer
{
private:
	typedef std::chrono::high_resolution_clock Clock;
	typedef Clock::time_point TimePoint;

	TimePoint start_;
	TimePoint last_;
	struct Seg
	{
		const char *name;
		long us;
	};
	std::vector<Seg> segs_;
public:
	PerfTimer() : start_(Clock::now()) , last_(start_) { }

	// Record a segment with the given name. Time is measured from the
	// previous mark() (or construction for the first call).
	void mark(const char *name)
	{
		TimePoint now = Clock::now();
		long us = std::chrono::duration_cast<std::chrono::microseconds>(now - last_).count();
		Seg seg = {};
		seg.name = name;
		seg.us = us;
		segs_.push_back(seg);
		last_ = now;
	}

	// Total elapsed time in milliseconds (one decimal place).
	double total_ms() const
	{
		TimePoint now = Clock::now();
		long us = std::chrono::duration_cast<std::chrono::microseconds>(now - start_).count();
		return us / 1000.0;
	}

	// Total elapsed up to the last mark(), in microseconds.
	long total_us_so_far() const
	{
		long total = 0;
		for (size_t i = 0; i < segs_.size(); ++i)
			total += segs_[i].us;
		return total;
	}

	// Format all segments as "name=12ms name2=34ms" (rounded integer ms).
	std::string segments_str() const
	{
		std::string result;
		for (size_t i = 0; i < segs_.size(); ++i)
		{
			if (i > 0)
				result += ' ';
			char buf[64];
			snprintf(buf, sizeof(buf), "%s=%ld", segs_[i].name, (segs_[i].us + 500) / 1000);
			result += buf;
		}
		return result;
	}

	// Access individual segment microseconds (for custom formatting).
	long segment_us(size_t index) const
	{
		return index < segs_.size() ? segs_[index].us : 0;
	}
};

}  // namespace zstfs
