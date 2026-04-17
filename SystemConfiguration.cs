using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Xml.Linq;
using SNUS_kolokvijum1;

namespace IndustrialProcessingSystem.Config
{
    public class SystemConfiguration
    {
        public int WorkerCount { get; set; }
        public int MaxQueueSize { get; set; }
        public List<Job> InitialJobs { get; set; }

        public static SystemConfiguration LoadFromXml(string filePath)
        {
            if (!File.Exists(filePath))
                throw new FileNotFoundException($"File {filePath} not found!");

            XDocument doc = XDocument.Load(filePath);

            var config = new SystemConfiguration();

            config.WorkerCount = int.Parse(doc.Root?.Element("WorkerCount")?.Value ?? "1");
            config.MaxQueueSize = int.Parse(doc.Root?.Element("MaxQueueSize")?.Value ?? "10");

            config.InitialJobs = doc.Root?.Element("Jobs")?.Elements("Job")
                .Select(j => new Job
                {
                    Id = Guid.NewGuid(),
                    Type = Enum.Parse<JobType>(j.Attribute("Type")?.Value ?? "IO", true),
                    Payload = j.Attribute("Payload")?.Value.Replace("_", "") ?? "",
                    Priority = int.Parse(j.Attribute("Priority")?.Value ?? "3")
                }).ToList() ?? new List<Job>();

            return config;
        }
    }
}