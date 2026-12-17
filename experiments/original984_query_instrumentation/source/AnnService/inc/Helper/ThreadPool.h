// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

#ifndef _SPTAG_HELPER_THREADPOOL_H_
#define _SPTAG_HELPER_THREADPOOL_H_

#include <atomic>
#include <queue>
#include <vector>
#include <thread>
#include <functional>
#include <mutex>
#include <condition_variable>

namespace SPTAG
{
    namespace Helper
    {
        class ThreadPool
        {
        public:
            class Abort : public IAbortOperation
            {
            private:
                std::atomic_bool m_stopped;

            public:
                Abort(bool p_status = true) { m_stopped = p_status; }
                ~Abort() {}
                virtual bool ShouldAbort() { return m_stopped.load(std::memory_order_acquire); }
                void SetAbort(bool p_status) { m_stopped.store(p_status, std::memory_order_release); }
            };

            class Job
            {
            public:
                virtual ~Job() {}
                virtual void exec(IAbortOperation* p_abort) = 0;

                virtual void exec(void* p_workspace, IAbortOperation* p_abort) = 0;
            };

            ThreadPool() {}

            ~ThreadPool() 
            {
                {
                    std::lock_guard<std::mutex> lock(m_lock);
                    m_abort.SetAbort(true);
                }
                m_cond.notify_all();
                for (auto&& t : m_threads)
                {
                    if (t.joinable())
                    {
                        const auto target = t.get_id();
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                     "thread_pool_join_begin pool=%p caller=%zu target=%zu same=%d\n",
                                     static_cast<void*>(this),
                                     std::hash<std::thread::id>{}(std::this_thread::get_id()),
                                     std::hash<std::thread::id>{}(target),
                                     std::this_thread::get_id() == target ? 1 : 0);
                        t.join();
                        SPTAGLIB_LOG(Helper::LogLevel::LL_Info,
                                     "thread_pool_join_end pool=%p caller=%zu target=%zu\n",
                                     static_cast<void*>(this),
                                     std::hash<std::thread::id>{}(std::this_thread::get_id()),
                                     std::hash<std::thread::id>{}(target));
                    }
                }
                m_threads.clear();
            }

            void init(int numberOfThreads = 1)
            {
                m_abort.SetAbort(false);
                for (int i = 0; i < numberOfThreads; i++)
                {
                    m_threads.emplace_back([this] {
                        Job *j;
                        while (get(j))
                        {
                            try
                            {
                                j->exec(&m_abort);
                            }
                            catch (std::exception &e)
                            {
                                SPTAGLIB_LOG(Helper::LogLevel::LL_Error, "ThreadPool: exception in %s %s\n",
                                             typeid(*j).name(), e.what());
                            }
                            delete j;
                            currentJobs--;
                        }   
                    });
                }
            }

            void add(Job* j)
            {
                {
                    std::lock_guard<std::mutex> lock(m_lock);
                    m_jobs.push(j);
                }
                m_cond.notify_one();
            }

            bool get(Job*& j)
            {
                std::unique_lock<std::mutex> lock(m_lock);
                while (m_jobs.empty() && !m_abort.ShouldAbort()) m_cond.wait(lock);
                if (!m_abort.ShouldAbort()) {
                    j = m_jobs.front();
                    currentJobs++;
                    m_jobs.pop();
                    return true;
                }
                return false;
            }

            size_t jobsize()
            {
                std::lock_guard<std::mutex> lock(m_lock);
                return m_jobs.size();
            }

            inline uint32_t runningJobs() { return currentJobs; }

            inline bool allClear() {
                size_t totaljobs = jobsize();
                if (totaljobs % 10000 == 0)
                    SPTAGLIB_LOG(Helper::LogLevel::LL_Info, "jobsize: %zu\n", totaljobs);
                return currentJobs == 0 && totaljobs == 0; 
            }

        protected:
            std::atomic_uint32_t currentJobs{ 0 };
            std::queue<Job*> m_jobs;
            Abort m_abort;
            std::mutex m_lock;
            std::condition_variable m_cond;
            std::vector<std::thread> m_threads;
        };
    }
}

#endif // _SPTAG_HELPER_THREADPOOL_H_
