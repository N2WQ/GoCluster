namespace GoCluster.WindowsTests
{
    // The saved Windows cluster test runs exactly once under go tool test2json.
    // Deadlines use the monitor's monotonic clock, never text or child timestamps.
    using System;
    using System.Collections.Generic;
    using System.IO;
    using System.Text;
    using System.Text.Json;

    public sealed class ClusterEvents
    {
        private const string Package = "dxcluster/internal/cluster";
        private const int MaxCases = 65536;
        private readonly int firstPassMs, idleMs, capMs;
        private long observed, lastPass, characters;
        private int records;
        private bool started, failed, harnessPass, ended, finished;
        private readonly StringBuilder output = new StringBuilder();
        private readonly HashSet<string> seen = new HashSet<string>(StringComparer.Ordinal);
        private readonly HashSet<string> active = new HashSet<string>(StringComparer.Ordinal);
        private readonly HashSet<string> paused = new HashSet<string>(StringComparer.Ordinal);
        private readonly List<string> passed = new List<string>();

        // Production applies one gap from launch and between passes. Accelerated
        // controls first allow their real tool and fault owner to start.
        public ClusterEvents(int idleMs, int capMs) : this(idleMs, idleMs, capMs) { }

        public ClusterEvents(int firstPassMs, int idleMs, int capMs)
        {
            if (firstPassMs <= 0 || idleMs <= 0 || capMs <= Math.Max(firstPassMs, idleMs))
                throw new ArgumentOutOfRangeException();
            this.firstPassMs = firstPassMs;
            this.idleMs = idleMs;
            this.capMs = capMs;
        }

        public string Output { get { return output.ToString(); } }
        public string[] Passed { get { return passed.ToArray(); } }
        public int Skipped { get; private set; }
        internal bool Failed => failed;

        private string Progress()
        {
            string last = passed.Count == 0 ? "(none)" : passed[passed.Count - 1];
            return $"elapsed={observed}ms idle={observed-lastPass}ms passed={passed.Count} active={active.Count} last pass={last}";
        }

        public void Check(long elapsedMs)
        {
            if (elapsedMs < observed) throw new InvalidDataException("Cluster monitor clock moved backwards");
            observed = elapsedMs;
            if (observed >= capMs) throw new TimeoutException("Cluster safety ceiling reached. " + Progress());
            if (observed - lastPass >= (passed.Count == 0 ? firstPassMs : idleMs))
                throw new TimeoutException("Cluster progress expired. " + Progress());
        }

        private static void Require(bool valid, string reason)
        {
            if (!valid) throw new InvalidDataException("Invalid cluster test event. " + reason);
        }

        // The native reader rejects truncated lines. Any thrown exception aborts
        // the job. Normal Go failures remain sticky while sibling diagnostics drain.
        public void Line(string json, long elapsedMs)
        {
            Check(elapsedMs);
            Require(!ended && !finished, "Record after package end");
            characters += json.Length;
            Require(++records <= 1000000 && characters <= 128L * 1024 * 1024, "Event stream limit exceeded");
            using var doc = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = 4 });
            var row = doc.RootElement;
            Require(row.ValueKind == JsonValueKind.Object, "Expected an object");
            var fields = new HashSet<string>(StringComparer.Ordinal);
            foreach (var field in row.EnumerateObject())
            {
                Require(fields.Add(field.Name), "Repeated field");
                if (field.Name == "Elapsed")
                    Require(field.Value.ValueKind == JsonValueKind.Number && field.Value.GetDouble() >= 0 &&
                            double.IsFinite(field.Value.GetDouble()), "Invalid elapsed time");
                else
                    Require(field.Value.ValueKind == JsonValueKind.String, "Expected a string");
            }
            Require(row.GetProperty("Package").GetString() == Package, "Wrong package");
            string action = row.GetProperty("Action").GetString();
            string name = row.TryGetProperty("Test", out var test) ? test.GetString() : null;
            Require(name == null || (name.Length != 0 && name.Length <= 4096), "Invalid test identity");
            if (action == "start")
            {
                Require(!started && name == null, "Duplicate or named package start");
                started = true;
                return;
            }
            Require(started, "Missing package start");
            if (action == "output")
            {
                string text = row.GetProperty("Output").GetString();
                Require(output.Length + text.Length <= 32 * 1024 * 1024, "Output limit exceeded");
                output.Append(text);
                // test2json can synthesize package success from a zero exit.
                // Only a package-level Go harness frame witnesses testing.M.Run.
                if (name == null && row.TryGetProperty("OutputType", out var kind) &&
                    kind.GetString() == "frame" && (text == "PASS\n" || text == "PASS\r\n"))
                {
                    Require(!harnessPass && active.Count == 0, "Duplicate or premature PASS frame");
                    harnessPass = true;
                }
                return;
            }
            if (name == null)
            {
                Require(action == "pass" || action == "fail", "Invalid package action");
                failed |= action == "fail";
                ended = true;
                return;
            }
            Require(!harnessPass, "Named event after PASS frame");
            switch (action)
            {
                case "run":
                    Require(seen.Count < MaxCases && seen.Add(name), "Case limit or duplicate RUN " + name);
                    active.Add(name);
                    break;
                case "pause":
                    Require(active.Contains(name) && paused.Add(name), "Invalid pause " + name);
                    break;
                case "cont":
                    Require(paused.Remove(name), "Invalid continuation " + name);
                    break;
                case "pass":
                case "fail":
                case "skip":
                    Require(!paused.Contains(name) && active.Remove(name), "Missing RUN or duplicate result " + name);
                    if (action == "pass")
                    {
                        passed.Add(name);
                        lastPass = elapsedMs;
                    }
                    else if (action == "skip") Skipped++;
                    else failed = true;
                    break;
                default:
                    throw new InvalidDataException("Invalid cluster test event. Unexpected action " + action);
            }
        }

        public void Finish(long elapsedMs)
        {
            Check(elapsedMs);
            if (finished || !ended || failed || !harnessPass || active.Count != 0 || passed.Count == 0)
                throw new InvalidDataException("Incomplete cluster test run. " + Progress());
            finished = true;
        }
    }
}
