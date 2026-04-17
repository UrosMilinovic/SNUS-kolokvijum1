using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using SNUS_kolokvijum1;

namespace IndustrialProcessingSystem.Core
{
    public class ProcessingSystem : IDisposable
    {
        private readonly int _maxQueueSize;
        private readonly PriorityQueue<Job, int> _jobQueue = new PriorityQueue<Job, int>();
        private readonly HashSet<Guid> _activeIds = new HashSet<Guid>();
        private readonly Dictionary<Guid, TaskCompletionSource<int>> _taskMap = new Dictionary<Guid, TaskCompletionSource<int>>();
        private readonly List<Job> _history = new List<Job>();
        private readonly object _lock = new object();

        private readonly System.Timers.Timer _reportTimer;
        private int _reportCounter = 0;

        public event Action<Job, int> JobCompleted;
        public event Action<Job, string> JobFailed;

        public ProcessingSystem(int workerCount, int maxQueueSize)
        {
            _maxQueueSize = maxQueueSize;

            // Initialization of worker threads
            for (int i = 0; i < workerCount; i++)
            {
                Task.Run(() => WorkerLoop());
            }

            // Timer for generating reports
            _reportTimer = new System.Timers.Timer(60000);
            _reportTimer.Elapsed += (s, e) => GenerateReport();
            _reportTimer.AutoReset = true;
            _reportTimer.Enabled = true;
        }

        public JobHandle Submit(Job job)
        {
            lock (_lock)
            {
                // Max Queue Size Check
                if (_jobQueue.Count >= _maxQueueSize)
                    throw new InvalidOperationException("System busy: Max queue size reached.");

                // Checking whether the job is already in the system(Idempotency Check)
                if (_activeIds.Contains(job.Id))
                    return new JobHandle(job.Id, _taskMap[job.Id].Task);

                var tcs = new TaskCompletionSource<int>();
                _taskMap[job.Id] = tcs;
                _activeIds.Add(job.Id);

                _jobQueue.Enqueue(job, job.Priority);

                Monitor.PulseAll(_lock);

                return new JobHandle(job.Id, tcs.Task);
            }
        }

        private void WorkerLoop()
        {
            while (true)
            {
                Job job = null;
                lock (_lock)
                {
                    while (_jobQueue.Count == 0)
                    {
                        Monitor.Wait(_lock);
                    }
                    job = _jobQueue.Dequeue();
                }

                if (job != null)
                {
                    _ = ProcessWithRetry(job);
                }
            }
        }

        private async Task ProcessWithRetry(Job job)
        {
            const int maxRetries = 2;
            while (job.RetryCount <= maxRetries)
            {
                try
                {
                    var cts = new CancellationTokenSource(2000);
                    var result = await ExecuteJobLogic(job, cts.Token);

                    FinalizeJob(job, result, true);
                    return;
                }
                catch (Exception ex)
                {
                    job.RetryCount++;
                    if (job.RetryCount > maxRetries)
                    {
                        FinalizeJob(job, -1, false, $"ABORT: Failed after {maxRetries + 1} attempts: {ex.Message}");
                        return;
                    }
                    // Delay before trying again
                    await Task.Delay(100); 
                }
            }
        }

        private void FinalizeJob(Job job, int result, bool success, string error = "")
        {
            TaskCompletionSource<int> tcs = null;

            lock (_lock)
            {
                if (_taskMap.TryGetValue(job.Id, out tcs))
                {
                    job.IsSuccessful = success;
                    job.ErrorMessage = error;

                    // Removing from active tracking and adding to history
                    _taskMap.Remove(job.Id);
                    _activeIds.Remove(job.Id);
                    _history.Add(job);
                }
            }

            // Event invocation outside of lock to prevent potential deadlocks in event handlers
            if (tcs != null)
            {
                if (success)
                {
                    tcs.SetResult(result);
                    JobCompleted?.Invoke(job, result);
                }
                else
                {
                    tcs.SetException(new Exception(error));
                    JobFailed?.Invoke(job, error);
                }
            }
        }

        private void GenerateReport()
        {
            List<Job> snapshot;
            lock (_lock)
            {
                snapshot = _history.ToList();
            }

            if (snapshot.Count == 0) return;

            // Data for report generation
            var stats = snapshot
            .GroupBy(j => j.Type)
            .Select(g => new {
                Type = g.Key,
                Count = g.Count(),
                FailedCount = g.Count(x => !x.IsSuccessful),
                AvgTime = g.Where(x => x.ExecutionTime.HasValue)
                           .Average(x => x.ExecutionTime.Value.TotalMilliseconds),
                SuccessRate = (double)g.Count(x => x.IsSuccessful) / g.Count() * 100
            });

            //Generating XML report
            XElement root = new XElement("ProcessingReport",
                new XAttribute("GeneratedAt", DateTime.Now),
                stats.Select(s => new XElement("Statistics",
                    new XAttribute("JobType", s.Type),
                    new XAttribute("Total", s.Count),
                    new XAttribute("AvgMs", s.AvgTime.ToString("F2")),
                    new XAttribute("SuccessRate", $"{s.SuccessRate:F2}%"),
                    new XAttribute("FailedCount", s.FailedCount)
                ))
            );

            string fileName = $"report_{(_reportCounter+1) % 10}.xml";
            root.Save(fileName);
            _reportCounter++;
        }

        public IEnumerable<Job> GetTopJobs(int n)
        {
            lock (_lock)
            {
                return _jobQueue.UnorderedItems
                    .OrderBy(x => x.Priority)
                    .Take(n)
                    .Select(x => x.Element)
                    .ToList();
            }
        }

        public Job GetJob(Guid id)
        {
            lock (_lock)
            {
                // Checking for finished jobs in history
                var finished = _history.FirstOrDefault(j => j.Id == id);
                if (finished != null) return finished;

                // Checking if the job is still in the queue
                var inQueue = _jobQueue.UnorderedItems.Select(x => x.Element).FirstOrDefault(j => j.Id == id);
                if (inQueue != null) return inQueue;

                // Checking if the job is currently being processed
                if (_activeIds.Contains(id))
                {
                    return new Job { Id = id, ErrorMessage = "Currently processing..." };
                }

                return null;
            }
        }

        private async Task<int> ExecuteJobLogic(Job job, CancellationToken ct)
        {
            var startTime = DateTime.Now;
            try
            {
                // When job type is PRIME
                if (job.Type == JobType.Prime)
                {
                    var parts = job.Payload.Split(',');
                    int limit = int.Parse(parts[0].Split(':')[1]);
                    // Limiting thread count to 8
                    int threadCount = Math.Clamp(int.Parse(parts[1].Split(':')[1]), 1, 8);

                    return await Task.Run(() =>
                    {
                        int count = 0;
                        Parallel.For(2, limit + 1, new ParallelOptions
                        {
                            MaxDegreeOfParallelism = threadCount,
                            CancellationToken = ct
                        }, i =>
                        {
                            if (IsPrime(i)) Interlocked.Increment(ref count);
                        });
                        return count;
                    }, ct);
                }
                // When job type is IO
                else
                {
                    int delay = int.Parse(job.Payload.Split(':')[1]);
                    await Task.Delay(delay, ct);
                    return Random.Shared.Next(0, 101);
                }
            }
            finally
            {
                // Timing the execution for reporting purposes
                job.ExecutionTime = DateTime.Now - startTime;
            }
        }

        private bool IsPrime(int number)
        {
            if (number < 2) return false;
            if (number == 2) return true;
            if (number % 2 == 0) return false;
            int boundary = (int)Math.Floor(Math.Sqrt(number));
            for (int i = 3; i <= boundary; i += 2)
                if (number % i == 0) return false;
            return true;
        }
        // Implements IDisposable to ensure proper cleanup of unmanaged resources and background timers
        // prevents potential memory leaks after the system is shut down.
        public void Dispose()
        {
            _reportTimer?.Dispose();
        }
    }
}