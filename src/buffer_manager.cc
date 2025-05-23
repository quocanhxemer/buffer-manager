#include <string>
#include <cstring>

#include "moderndbs/buffer_manager.h"
#include "moderndbs/file.h"

#include <iostream>
using namespace std;


namespace moderndbs {

char* BufferFrame::get_data() {
    return data.get();
}


// helper function
void BufferFrame::sync_page(bool is_read) {
    std::unique_ptr<File> file = File::open_file(std::to_string(
        BufferManager::get_segment_id(id)
    ).c_str(), File::WRITE);

    const size_t page_id = BufferManager::get_segment_page_id(id);

    const size_t min_size = (page_id + 1) * page_size;
    if (file->size() < min_size) 
        file->resize(min_size);

    if (is_read)
        file->read_block(page_id * page_size, page_size, data.get());
    else 
        file->write_block(data.get(), page_id * page_size, page_size);
}


BufferManager::BufferManager(size_t page_size, size_t page_count) : page_size(page_size), page_count(page_count) {}


BufferManager::~BufferManager() {
    auto flush_pages = [] (std::list<std::shared_ptr<BufferFrame>>& buffer_list) -> void {
        for (auto page : buffer_list) {
            if (page->dirty.load()) {
                page->mutex.lock();
                page->sync_page(false);
                page->mutex.unlock();
            }
        }
    };

    mutex.lock();
    flush_pages(fifo_list);
    flush_pages(lru_list);
    mutex.unlock();
}


void BufferManager::evict_pages()  {
    auto process = [] (
        std::list<std::shared_ptr<BufferFrame>>& buffer_list, 
        std::unordered_map<uint64_t, std::list<std::shared_ptr<BufferFrame>>::iterator>& map
    ) -> bool {
        for (auto page : buffer_list) {

            if (page->fixed_count.load() == 0) {
                page->mutex.lock();

                if (page->dirty.load()) 
                    page->sync_page(false);

                auto it = map.find(page->id);
                page->mutex.unlock();

                buffer_list.erase(it->second);
                map.erase(it);

                return true;
            } 
        }

        return false;
    };

    if (!process(fifo_list, fifo_map) && !process(lru_list, lru_map)) {
        mutex.unlock();
        throw buffer_full_error{};
    }
}


BufferFrame& BufferManager::fix_page(uint64_t page_id, bool exclusive) {
    mutex.lock();
    auto fifo_it = fifo_map.find(page_id);
    if (fifo_it != fifo_map.end()) {
        auto page = *(fifo_it->second);

        fifo_list.erase(fifo_it->second);
        fifo_map.erase(fifo_it);
        lru_list.push_back(page);
        lru_map[page_id] = std::prev(lru_list.end());

        page->fixed_count++;
        page->locked_exclusively = exclusive;

        mutex.unlock();

        if (exclusive) {
            page->mutex.lock();
        } else {
            page->mutex.lock_shared();
        }

        return *page;
    }

    auto lru_it = lru_map.find(page_id);
    if (lru_it != lru_map.end()) {
        auto page = *(lru_it->second);

        lru_list.erase(lru_it->second);
        lru_map.erase(lru_it);
        lru_list.push_back(page);
        lru_map[page_id] = std::prev(lru_list.end());

        page->fixed_count++;
        page->locked_exclusively = exclusive;

        mutex.unlock();

        if (exclusive) {
            page->mutex.lock();
        } else {
            page->mutex.lock_shared();
        }

        return *page;
    }

    if (fifo_list.size() + lru_list.size() >= page_count) {
        evict_pages();
    }
    

    auto page = std::make_shared<BufferFrame>();
    page->data = std::shared_ptr<char[]>(new char[page_size]);
    memset(page->get_data(), 0, page_size);

    fifo_list.emplace_back(page);
    fifo_map[page_id] = std::prev(fifo_list.end());
    page->fixed_count++;
    mutex.unlock();

    page->mutex.lock();
    page->id = page_id;
    page->page_size = page_size;

    page->locked_exclusively = exclusive;

    page->sync_page(true);
    page->mutex.unlock();

    if (exclusive) {
        page->mutex.lock();
    } else {
        page->mutex.lock_shared();
    }

    return *page;
}


void BufferManager::unfix_page(BufferFrame& page, bool is_dirty) {
    if (page.locked_exclusively) {
        page.mutex.unlock();
    } else {
        page.mutex.unlock_shared();
    }
    page.dirty.store(is_dirty);
    page.fixed_count--;
}


std::vector<uint64_t> BufferManager::get_fifo_list() const {
    mutex.lock_shared();
    std::vector<uint64_t> res;

    for (auto page : fifo_list) {
        res.push_back(page->id);
    }

    mutex.unlock_shared();
    return res;
}


std::vector<uint64_t> BufferManager::get_lru_list() const {
    mutex.lock_shared();
    std::vector<uint64_t> res;

    for (auto page : lru_list) {
        res.push_back(page->id);
    }

    mutex.unlock_shared();
    return res;
}

}  // namespace moderndbs
