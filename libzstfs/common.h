// common.h
//
// Shared utility helpers used across the library and daemon.

#pragma once

#include <cstddef>
#include <chrono>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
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

// FlatList<T>
//
// Vector-backed doubly-linked list.  Nodes live in a contiguous vector。
// The free list reuses erased slots so iterators stay stable.
template<typename T>
class FlatList
{
private:
	struct Slot
	{
		T data;
		size_t prev;
		size_t next;
	};

public:
	class iterator
	{
	public:
		iterator() : idx_(kNone), list_(NULL) {}
		iterator(size_t idx, FlatList *list) : idx_(idx), list_(list) {}

		T& operator*() const { return list_->slots_[idx_].data; }
		T* operator->() const { return &list_->slots_[idx_].data; }

		iterator& operator++()
		{
			idx_ = list_->slots_[idx_].next;
			return *this;
		}
		iterator operator++(int)
		{
			iterator tmp = *this;
			++*this;
			return tmp;
		}
		iterator& operator--()
		{
			idx_ = list_->slots_[idx_].prev;
			return *this;
		}
		iterator operator--(int)
		{
			iterator tmp = *this;
			--*this;
			return tmp;
		}

		bool operator==(const iterator &o) const { return idx_ == o.idx_; }
		bool operator!=(const iterator &o) const { return idx_ != o.idx_; }

		size_t index() const { return idx_; }

	private:
		size_t idx_;
		FlatList *list_;
		friend class FlatList;
	};

	class const_iterator
	{
	public:
		const_iterator() : idx_(kNone), list_(NULL) {}
		const_iterator(typename FlatList<T>::iterator it)
			: idx_(it.idx_), list_(it.list_) {}
		const_iterator(size_t idx, const FlatList *list) : idx_(idx), list_(list) {}

		const T& operator*() const { return list_->slots_[idx_].data; }
		const T* operator->() const { return &list_->slots_[idx_].data; }

		const_iterator& operator++()
		{
			idx_ = list_->slots_[idx_].next;
			return *this;
		}
		const_iterator operator++(int)
		{
			const_iterator tmp = *this;
			++*this;
			return tmp;
		}
		const_iterator& operator--()
		{
			idx_ = list_->slots_[idx_].prev;
			return *this;
		}
		const_iterator operator--(int)
		{
			const_iterator tmp = *this;
			--*this;
			return tmp;
		}

		bool operator==(const const_iterator &o) const { return idx_ == o.idx_; }
		bool operator!=(const const_iterator &o) const { return idx_ != o.idx_; }

		size_t index() const { return idx_; }

	private:
		size_t idx_;
		const FlatList *list_;
		friend class FlatList;
	};

	FlatList() : head_(kNone), tail_(kNone), free_head_(kNone), size_(0) {}

	iterator begin() { return iterator(head_, this); }
	iterator end() { return iterator(kNone, this); }
	const_iterator begin() const { return const_iterator(head_, this); }
	const_iterator end() const { return const_iterator(kNone, this); }

	bool empty() const { return size_ == 0; }
	size_t size() const { return size_; }
	size_t slot_count() const { return slots_.size(); }
	// Total bytes used by the slot vector (slots * sizeof(Slot)).
	size_t slot_bytes() const { return slots_.size() * sizeof(Slot); }

	T& front() { return slots_[head_].data; }
	const T& front() const { return slots_[head_].data; }
	T& back() { return slots_[tail_].data; }
	const T& back() const { return slots_[tail_].data; }

	// Insert value before pos.  Returns iterator to the new element.
	iterator insert(iterator pos, const T& value)
	{
		size_t idx = alloc_slot();
		new (&slots_[idx].data) T(value);
		link_before(pos.idx_, idx);
		++size_;
		return iterator(idx, this);
	}

	iterator insert(iterator pos, T&& value)
	{
		size_t idx = alloc_slot();
		new (&slots_[idx].data) T(std::move(value));
		link_before(pos.idx_, idx);
		++size_;
		return iterator(idx, this);
	}

	// Construct a new element in-place before pos.
	template<typename... Args>
	iterator emplace(iterator pos, Args&&... args)
	{
		size_t idx = alloc_slot();
		new (&slots_[idx].data) T(std::forward<Args>(args)...);
		link_before(pos.idx_, idx);
		++size_;
		return iterator(idx, this);
	}

	// Erase the element at pos.  Returns iterator to the next element.
	iterator erase(iterator pos)
	{
		size_t idx = pos.idx_;
		size_t next_idx = slots_[idx].next;
		unlink(idx);
		slots_[idx].data.~T();
		free_slot(idx);
		--size_;
		return iterator(next_idx, this);
	}

	// Move element at pos to position before new_pos.
	iterator move(iterator pos, iterator new_pos)
	{
		if (pos == new_pos)
			return pos;
		size_t idx = pos.idx_;
		size_t target = new_pos.idx_;
		unlink(idx);
		link_before(target, idx);
		return iterator(idx, this);
	}

	void push_front(const T& v) { insert(begin(), v); }
	void push_back(const T& v) { insert(end(), v); }
	void pop_front() { erase(begin()); }
	void pop_back() { erase(--end()); }

private:
	friend class iterator;
	friend class const_iterator;

	static const size_t kNone = static_cast<size_t>(-1);

	std::vector<Slot> slots_;
	size_t head_;
	size_t tail_;
	size_t free_head_;
	size_t size_;

	// Allocate a raw slot from the free list or vector end.  Returns index.
	// The slot's data is uninitialized / contains garbage from free list.
	size_t alloc_slot()
	{
		if (free_head_ != kNone)
		{
			size_t idx = free_head_;
			free_head_ = slots_[idx].next;
			slots_[idx].prev = kNone;
			slots_[idx].next = kNone;
			return idx;
		}
		size_t idx = slots_.size();
		slots_.emplace_back();
		slots_.back().prev = kNone;
		slots_.back().next = kNone;
		return idx;
	}

	// Return a raw slot to the free list.  Caller must have called unlink()
	// and destroyed the data first.
	void free_slot(size_t idx)
	{
		slots_[idx].prev = kNone;
		slots_[idx].next = free_head_;
		free_head_ = idx;
	}

	// Link node `idx` just before node `before` (kNone means append to tail).
	void link_before(size_t before, size_t idx)
	{
		if (before == kNone)
		{
			// Append at end.
			slots_[idx].prev = tail_;
			slots_[idx].next = kNone;
			if (tail_ != kNone)
				slots_[tail_].next = idx;
			else
				head_ = idx;
			tail_ = idx;
		}
		else
		{
			size_t prev_of_before = slots_[before].prev;
			slots_[idx].prev = prev_of_before;
			slots_[idx].next = before;
			slots_[before].prev = idx;
			if (prev_of_before != kNone)
				slots_[prev_of_before].next = idx;
			else
				head_ = idx;
		}
	}

	// Unlink node `idx` from the list.  Does not touch free list or data.
	void unlink(size_t idx)
	{
		size_t p = slots_[idx].prev;
		size_t n = slots_[idx].next;
		if (p != kNone)
			slots_[p].next = n;
		else
			head_ = n;
		if (n != kNone)
			slots_[n].prev = p;
		else
			tail_ = p;
		slots_[idx].prev = kNone;
		slots_[idx].next = kNone;
	}
};

// LRU cache with byte-capacity eviction.  Built on FlatList + unordered_map.
template<typename Key, typename Value, typename Hash>
class LruCache
{
private:
	struct Entry
	{
		Key key;
		Value value;
		size_t bytes;
	};

	typedef FlatList<Entry> ListType;
	typedef typename ListType::iterator ListIter;
	typedef typename ListType::const_iterator ListCIter;

public:
	explicit LruCache(size_t capacity_bytes = 0)
		: capacity_(capacity_bytes), current_bytes_(0) {}

	void set_capacity(size_t capacity_bytes) { capacity_ = capacity_bytes; }
	size_t capacity() const { return capacity_; }
	size_t current_bytes() const { return current_bytes_; }
	bool empty() const { return list_.empty(); }
	size_t size() const { return list_.size(); }
	size_t slot_count() const { return list_.slot_count(); }

	// Estimate total memory used by this cache (slots + hash table + per-value
	// heap payload reported by value_size).
	template<typename ValueSizeFunc>
	size_t total_bytes_estimate(ValueSizeFunc value_size) const
	{
		size_t total = 0;
		// FlatList slots (Entry + prev/next indices)
		total += list_.slot_bytes();
		// Hash table: bucket array + per-node overhead
		total += map_.bucket_count() * sizeof(void*);
		total += map_.size() * (sizeof(Key) + sizeof(size_t) + sizeof(void*));
		// Per-entry payload heap
		for (auto it = list_.begin(); it != list_.end(); ++it)
			total += value_size((*it).value);
		return total;
	}

	// Access the LRU (oldest) entry.  Undefined if empty().
	const Key& front_key() const { return list_.front().key; }
	Value& front_value() { return list_.front().value; }
	const Value& front_value() const { return list_.front().value; }

	// Evict the LRU (oldest) entry.  No-op if empty.
	void evict_front()
	{
		if (list_.empty())
			return;
		map_.erase(list_.front().key);
		current_bytes_ -= list_.front().bytes;
		list_.pop_front();
	}

	// Look up `key`.  On hit, moves entry to MRU (back) and returns a
	// pointer to the value.  Returns NULL on miss.  The pointer is valid
	// only until the next mutating operation (put, evict, etc.).
	Value* get(const Key& key)
	{
		auto it = map_.find(key);
		if (it == map_.end())
			return NULL;
		ListIter lit = it->second;
		list_.move(lit, list_.end());
		return &(*lit).value;
	}

	// Insert a key-value pair with the given byte cost.  If the entry
	// already exists, it is refreshed (moved to MRU) and its size updated.
	// Returns true on success, false if the single entry exceeds capacity.
	bool put(const Key& key, const Value& value, size_t value_bytes)
	{
		if (value_bytes > capacity_)
			return false;
		auto it = map_.find(key);
		if (it != map_.end())
		{
			ListIter lit = it->second;
			current_bytes_ -= (*lit).bytes;
			(*lit).value = value;
			(*lit).bytes = value_bytes;
			current_bytes_ += value_bytes;
			list_.move(lit, list_.end());
			evict_if_needed();
			return true;
		}
		evict_for(value_bytes);
		if (current_bytes_ + value_bytes > capacity_)
			return false;
		Entry e = {};
		e.key = key;
		e.value = value;
		e.bytes = value_bytes;
		ListIter lit = list_.insert(list_.end(), std::move(e));
		map_[key] = lit;
		current_bytes_ += value_bytes;
		return true;
	}

private:
	void evict_for(size_t need)
	{
		while (current_bytes_ + need > capacity_ && !list_.empty())
			evict_front();
	}

	void evict_if_needed()
	{
		while (current_bytes_ > capacity_ && !list_.empty())
			evict_front();
	}

	ListType list_;
	std::unordered_map<Key, ListIter, Hash> map_;
	size_t capacity_;
	size_t current_bytes_;
};

}  // namespace zstfs
