// igniter.cpp
//
// Implementation of the shared periodic task scheduler. See igniter.h.

#include "zstfs/igniter.h"

#include <zstfs/pe_log.h>

namespace zstfs
{

Igniter::~Igniter()
{
	{
		std::lock_guard<std::mutex> lock(mutex_);
		stop_ = true;
	}
	cv_.notify_one();
	if (thread_.joinable())
		thread_.join();
}

Igniter::Handle Igniter::register_task(uint32_t interval_seconds, Task task)
{
	uint32_t ticks = interval_seconds / kTickSeconds;
	if (ticks == 0)
		ticks = 1;

	std::lock_guard<std::mutex> lock(mutex_);
	Handle h = next_handle_++;
	Entry e = { h, ticks, ticks, std::move(task) };
	entries_.push_back(std::move(e));
	return h;
}

void Igniter::unregister(Handle handle)
{
	if (handle == 0)
		return;
	std::lock_guard<std::mutex> lock(mutex_);
	for (size_t i = 0; i < entries_.size(); ++i)
	{
		if (entries_[i].handle == handle)
		{
			entries_.erase(entries_.begin() + i);
			return;
		}
	}
}

void Igniter::run()
{
	std::unique_lock<std::mutex> lock(mutex_);
	while (!stop_)
	{
		// sleep one tick
		if (cv_.wait_for(lock, std::chrono::seconds(kTickSeconds),
				[this] { return stop_; }))
		{
			break;
		}

		// decrement counters, collect tasks that are due
		std::vector<Task> due;
		for (Entry &e : entries_)
		{
			if (e.remaining_ticks > 0)
				--e.remaining_ticks;
			if (e.remaining_ticks == 0)
			{
				due.push_back(e.task);
				e.remaining_ticks = e.interval_ticks;
			}
		}

		// invoke outside the lock so tasks can do their own locking
		lock.unlock();
		for (const Task &t : due)
			t();
		lock.lock();
	}
}

}  // namespace zstfs
