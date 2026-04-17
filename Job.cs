using System;
using System.Threading.Tasks;

namespace SNUS_kolokvijum1
{
    public enum JobType { Prime, IO }

    public class Job
    {
        public Guid Id { get; set; } = Guid.NewGuid();
        public JobType Type { get; set; }
        public string Payload { get; set; }
        public int Priority { get; set; }

        public int RetryCount { get; set; } = 0;
        public TimeSpan? ExecutionTime { get; set; }
        public bool IsSuccessful { get; set; }
        public string ErrorMessage { get; set; }

        public Job() { }

        public Job(JobType type, string payload, int priority)
        {
            Type = type;
            Payload = payload;
            Priority = priority;
        }

        public override string ToString()
        {
            return $"[{Type}] ID: {Id.ToString().Substring(0,8)}... | Priority: {Priority} | Retries: {RetryCount}";
        }
    }

}