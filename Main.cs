using System;
using System.IO;
using System.Threading.Tasks;
using IndustrialProcessingSystem.Core;
using IndustrialProcessingSystem.Config;
using SNUS_kolokvijum1;

namespace IndustrialProcessingSystem
{
    class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("=== Industrial Processing System Started ===\n");

            try
            {
 
                var config = SystemConfiguration.LoadFromXml("SystemConfig.xml");

                using var system = new ProcessingSystem(config.WorkerCount, config.MaxQueueSize);

                // Subscribe to events for logging
                system.JobCompleted += (job, result) => {
                    string log = $"[{DateTime.Now:HH:mm:ss}] [SUCCESS] Job {job.Id} | Result: {result} | Duration: {job.ExecutionTime?.TotalMilliseconds:F0}ms";
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine(log);
                    Console.ResetColor();
                    _ = File.AppendAllTextAsync("log.txt", log + Environment.NewLine);
                };

                system.JobFailed += (job, error) => {
                    string log = $"[{DateTime.Now:HH:mm:ss}] [FAILED]  Job {job.Id} | Error: {error} | Times attempted: {job.RetryCount}";
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine(log);
                    Console.ResetColor();
                    _ = File.AppendAllTextAsync("log.txt", log + Environment.NewLine);
                };

                //Initial job submission
                foreach (var job in config.InitialJobs)
                {
                    system.Submit(job);
                }

                // Delay in attempt to ensure initial jobs are processed first and logs are visible
                await Task.Delay(500);


                for (int i = 0; i < config.WorkerCount; i++)
                {
                    int producerId = i;
                    _ = Task.Run(async () => {
                        while (true)
                        {
                            var type = Random.Shared.Next(0, 2) == 0 ? JobType.Prime : JobType.IO;
                            int priority = Random.Shared.Next(1, 6);

                            string payload;
                            if (type == JobType.Prime)
                            {
                                int limit = Random.Shared.Next(100, 50001);
                                int threads = Random.Shared.Next(1, 9);
                                payload = $"numbers:{limit},threads:{threads}";
                            }
                            else
                            {
                                int delay = Random.Shared.Next(100, 5001);
                                payload = $"delay:{delay}";
                            }

                            var job = new Job(type, payload, priority);

                            try
                            {
                                system.Submit(job);
                            }
                            catch (Exception ex)
                            {
                                Console.WriteLine($"[REJECTED] Producer {producerId}: {ex.Message}");
                            }

                            // Delay before producing next job to avoid overwhelming the system
                            await Task.Delay(Random.Shared.Next(2000, 5001));
                        }
                    });
                }

                Console.ReadLine();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Critical error: {ex.Message}");
            }
        }
    }
}