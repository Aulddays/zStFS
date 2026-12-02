// igniter.h
//
// Igniter is a background timer that fires periodic tasks, such as
// lazy flush for ActiveStore, Actions, etc.

#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>
#include <chrono>
#include <condition_variable>

namespace zstfs
{

class Igniter
{
public:
	typedef uint64_t Handle;
	typedef std::function<void()> Task;

	Igniter() :thread_(&Igniter::run, this) { }
	~Igniter();

	// register adds a periodic task and returns an opaque handle.
	Handle register_task(uint32_t interval_seconds, Task task);

	void unregister(Handle handle);

private:
	void run();

	struct Entry
	{
		Handle handle;
		uint32_t interval_ticks;   // interval in units of kTickSeconds
		uint32_t remaining_ticks;  // ticks until next fire
		Task task;
	};

	static const uint32_t kTickSeconds = 1;

	std::mutex mutex_;
	std::condition_variable cv_;
	bool stop_ = false;
	Handle next_handle_ = 1;
	std::vector<Entry> entries_;
	std::thread thread_;
};

}  // namespace zstfs
