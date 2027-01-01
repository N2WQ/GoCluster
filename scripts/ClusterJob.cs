namespace GoCluster.WindowsTests
{
    // Native owner for the single monitored Go test2json invocation in test-windows.ps1.
    // The private job is attached at creation, including inside an enclosing CI job.
    // No detached timer, output reader or process-tree enumeration owns cleanup.
    using System;
    using System.ComponentModel;
    using System.Diagnostics;
    using System.IO;
    using System.Runtime.InteropServices;
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;

    public static class ClusterJob {
        const uint Suspended = 4, ExtendedStartup = 0x80000, NoWindow = 0x08000000;
        const uint StartUseStdHandles = 0x100, KillOnJobClose = 0x2000;
        const int JobList = 0x2000d, HandleList = 0x20002, BrokenPipe = 109;
        const int DrainMs = 5000, RetirementMs = 10000;

        [StructLayout(LayoutKind.Sequential)]
        struct StartupInfo {
            public uint Size;
            public IntPtr Reserved, Desktop, Title;
            public uint X, Y, Width, Height, XChars, YChars, Fill, Flags;
            public ushort ShowWindow, ReservedBytes;
            public IntPtr ReservedData, Input, Output, Error;
        }
        [StructLayout(LayoutKind.Sequential)]
        struct StartupInfoEx { public StartupInfo Info; public IntPtr Attributes; }
        [StructLayout(LayoutKind.Sequential)]
        struct ProcessInfo { public IntPtr Process, Thread; public uint ProcessID, ThreadID; }

        [DllImport("kernel32.dll", SetLastError=true)]
        static extern IntPtr CreateJobObjectW(IntPtr security, IntPtr name);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool SetInformationJobObject(IntPtr job, int type, byte[] value, int length);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool QueryInformationJobObject(IntPtr job, int type, [Out] byte[] value, int length, IntPtr unused);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool IsProcessInJob(IntPtr process, IntPtr job, out bool member);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool TerminateJobObject(IntPtr job, uint code);
        [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
        static extern IntPtr CreateFileW(string path, uint access, uint share, IntPtr security, uint disposition, uint flags, IntPtr template);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool CreatePipe(out IntPtr read, out IntPtr write, IntPtr security, uint bytes);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool SetHandleInformation(IntPtr handle, uint mask, uint flags);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool PeekNamedPipe(IntPtr pipe, IntPtr buffer, uint bytes, IntPtr read, out uint available, IntPtr left);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool ReadFile(IntPtr pipe, [Out] byte[] buffer, uint count, out uint read, IntPtr overlapped);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool InitializeProcThreadAttributeList(IntPtr list, int count, uint flags, ref UIntPtr bytes);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool UpdateProcThreadAttribute(IntPtr list, uint flags, IntPtr key, IntPtr value, UIntPtr bytes,
            IntPtr previous, IntPtr previousBytes);
        [DllImport("kernel32.dll")]
        static extern void DeleteProcThreadAttributeList(IntPtr list);
        [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
        static extern bool CreateProcessW(string image, StringBuilder command, IntPtr processSecurity, IntPtr threadSecurity,
            bool inherit, uint flags, IntPtr environment, string directory, ref StartupInfoEx startup, out ProcessInfo info);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern uint ResumeThread(IntPtr thread);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern uint WaitForSingleObject(IntPtr handle, uint milliseconds);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool GetExitCodeProcess(IntPtr process, out uint status);
        [DllImport("kernel32.dll", SetLastError=true)]
        static extern bool CloseHandle(IntPtr handle);

        static Exception Native(string operation) {
            var error = new Win32Exception(Marshal.GetLastWin32Error());
            return new InvalidOperationException(operation + ": " + error.Message, error);
        }

        // Quote one Windows argv entry, including embedded quotes and trailing
        // backslashes. No command shell or PATH lookup participates in launch.
        static void Argument(StringBuilder command, string arg) {
            if (arg == null || arg.IndexOf('\0') >= 0) throw new ArgumentException("Invalid cluster argument");
            if (command.Length != 0) command.Append(' ');
            command.Append('"');
            int slashes = 0;
            foreach (char ch in arg) {
                if (ch == '\\') { slashes++; continue; }
                command.Append('\\', ch == '"' ? slashes * 2 + 1 : slashes);
                command.Append(ch);
                slashes = 0;
            }
            command.Append('\\', slashes * 2).Append('"');
        }

        static void Attribute(IntPtr list, int key, IntPtr value, int count) {
            if (!UpdateProcThreadAttribute(list, 0, new IntPtr(key), value, new UIntPtr((uint)(IntPtr.Size * count)),
                IntPtr.Zero, IntPtr.Zero)) throw Native("Set cluster startup attribute " + key);
        }

        // Attribute values must remain live until CreateProcessW returns. Only
        // stdin and the two pipe writers are inheritable. In particular the job
        // and the runner.lock handle stay in the supervising process.
        static void Launch(string image, StringBuilder command, string directory, IntPtr job,
                           ref StartupInfoEx startup, ref ProcessInfo child) {
            UIntPtr bytes = UIntPtr.Zero;
            if (InitializeProcThreadAttributeList(IntPtr.Zero, 2, 0, ref bytes) ||
                Marshal.GetLastWin32Error() != 122 || bytes.ToUInt64() == 0 || bytes.ToUInt64() > 4096)
                throw new InvalidOperationException("Invalid cluster startup attribute size");
            IntPtr values = IntPtr.Zero;
            bool initialized = false;
            startup.Attributes = Marshal.AllocHGlobal((int)bytes.ToUInt64());
            try {
                if (!InitializeProcThreadAttributeList(startup.Attributes, 2, 0, ref bytes))
                    throw Native("Initialize cluster startup attributes");
                initialized = true;
                values = Marshal.AllocHGlobal(4 * IntPtr.Size);
                Marshal.WriteIntPtr(values, job);
                IntPtr handles = IntPtr.Add(values, IntPtr.Size);
                var stdio = new[] { startup.Info.Input, startup.Info.Output, startup.Info.Error };
                for (int i = 0; i < stdio.Length; i++) {
                    if (!SetHandleInformation(stdio[i], 1, 1)) throw Native("Mark cluster standard handle inheritable");
                    Marshal.WriteIntPtr(handles, i * IntPtr.Size, stdio[i]);
                }
                Attribute(startup.Attributes, JobList, values, 1);
                Attribute(startup.Attributes, HandleList, handles, 3);
                startup.Info.Size = (uint)Marshal.SizeOf<StartupInfoEx>();
                startup.Info.Flags = StartUseStdHandles;
                if (!CreateProcessW(image, command, IntPtr.Zero, IntPtr.Zero, true,
                    Suspended | ExtendedStartup | NoWindow, IntPtr.Zero, directory, ref startup, out child))
                    throw Native("Launch cluster tool in private job");
            } finally {
                if (initialized) DeleteProcThreadAttributeList(startup.Attributes);
                Marshal.FreeHGlobal(startup.Attributes);
                Marshal.FreeHGlobal(values);
            }
        }

        static bool Exited(IntPtr process) {
            uint status = WaitForSingleObject(process, 0);
            if (status == 258) return false;
            if (status != 0) throw Native("Poll cluster process");
            return true;
        }

        static bool Empty(IntPtr job) {
            // JOBOBJECT_BASIC_ACCOUNTING_INFORMATION.ActiveProcesses
            var accounting = new byte[48];
            if (!QueryInformationJobObject(job, 1, accounting, accounting.Length, IntPtr.Zero))
                throw Native("Query cluster job accounting");
            return BitConverter.ToUInt32(accounting, 40) == 0;
        }

        // Exactly one reader per private pipe. Read at most the bytes already
        // available, once per turn, so chatter, splits, EOF and a held writer
        // cannot block the other pipe or postpone a deadline check.
        static int Read(IntPtr pipe, byte[] buffer, ref bool eof) {
            if (eof) return 0;
            if (!PeekNamedPipe(pipe, IntPtr.Zero, 0, IntPtr.Zero, out uint available, IntPtr.Zero)) {
                if (Marshal.GetLastWin32Error() != BrokenPipe) throw Native("Peek cluster pipe");
                eof = true;
                return 0;
            }
            if (available == 0) return 0;
            if (!ReadFile(pipe, buffer, Math.Min(available, (uint)buffer.Length), out uint read, IntPtr.Zero))
                throw Native("Read cluster pipe");
            if (read == 0) throw new IOException("Unexpected empty cluster pipe read");
            return (int)read;
        }

        static void Monitor(IntPtr job, IntPtr process, IntPtr stdout, IntPtr stderr,
                            ClusterEvents events, Stopwatch timer, Overlap worker) {
            var utf8 = new UTF8Encoding(false, true);
            var block = new byte[16384];
            var line = new byte[1024 * 1024];
            int used = 0;
            bool outputEnded = false, errorEnded = false;
            long exitedAt = -1;
            while (true) {
                events.Check(timer.ElapsedMilliseconds);
                if (worker != null && worker.stop) throw new OperationCanceledException("Foreground stopped");
                int errors = Read(stderr, block, ref errorEnded);
                // The converter's stdout is the sole event stream. Tool stderr
                // is never progress or a second source of package success.
                if (errors != 0)
                    throw new InvalidDataException("Cluster tool stderr: " + utf8.GetString(block, 0, errors));
                int bytes = Read(stdout, block, ref outputEnded);
                for (int i = 0; i < bytes; i++) {
                    if (block[i] != '\n') {
                        if (used == line.Length) throw new InvalidDataException("Cluster event exceeds 1 MiB");
                        line[used++] = block[i];
                        continue;
                    }
                    if (used > 0 && line[used-1] == '\r') used--;
                    string json = utf8.GetString(line, 0, used);
                    long observed = timer.ElapsedMilliseconds;
                    events.Check(observed);
                    events.Line(json, observed);
                    if (worker != null && events.Failed) worker.failed = true;
                    used = 0;
                }
                if (outputEnded && used != 0) throw new InvalidDataException("Partial cluster event at EOF");
                if (exitedAt < 0 && Exited(process)) exitedAt = timer.ElapsedMilliseconds;
                if (exitedAt >= 0) {
                    if (timer.ElapsedMilliseconds - exitedAt >= DrainMs)
                        throw new TimeoutException("Cluster root exited with a live descendant or held output");
                    if (outputEnded && errorEnded && Empty(job)) break;
                }
                if (bytes == 0) Thread.Sleep(5);
            }
            if (!GetExitCodeProcess(process, out uint status)) throw Native("Read cluster tool exit code");
            if (status != 0) throw new InvalidOperationException("Cluster tool exited with status " + status);
            events.Check(timer.ElapsedMilliseconds);
            events.Finish(timer.ElapsedMilliseconds);
        }

        static void Record(ref Exception failure, Exception error) {
            failure = failure == null ? error : new AggregateException(failure, error);
        }

        static void Close(ref IntPtr handle, ref Exception failure) {
            if (handle == IntPtr.Zero || handle == new IntPtr(-1)) return;
            if (!CloseHandle(handle)) Record(ref failure, Native("Close cluster handle"));
            handle = IntPtr.Zero;
        }

        static void CloseStdio(ref StartupInfo info, ref Exception failure) {
            Close(ref info.Input, ref failure);
            Close(ref info.Output, ref failure);
            Close(ref info.Error, ref failure);
        }

        // Termination requests are asynchronous. Both the exact root handle
        // and the private job accounting must confirm retirement before reuse.
        static void Retire(IntPtr job, IntPtr process) {
            if (Empty(job) && (process == IntPtr.Zero || Exited(process))) return;
            if (!TerminateJobObject(job, 1)) throw Native("Terminate cluster job");
            var timer = Stopwatch.StartNew();
            while (!Empty(job) || (process != IntPtr.Zero && !Exited(process))) {
                if (timer.ElapsedMilliseconds >= RetirementMs)
                    throw new TimeoutException("Cluster job retirement unconfirmed");
                Thread.Sleep(5);
            }
        }

        // One optional worker shares the supervisor's lease. The foreground
        // may launch tools only after Launch has closed its inheritable handles.
        // Observe early launch failure too, and join before inspecting output.
        public sealed class Overlap {
            readonly TaskCompletionSource<bool> ready = new TaskCompletionSource<bool>();
            Task run;
            internal volatile bool stop;
            internal volatile bool failed;
            public bool Failed => failed || run.IsFaulted || run.IsCanceled;

            public void Start(string image, string[] args, string directory, ClusterEvents events, FileStream lease) {
                run = Task.Run(() => RunCore(image, args, directory, events, lease, this));
                Task.WaitAny(ready.Task, run);
            }

            public void Join(bool cancel) {
                stop = cancel;
                if (run != null) run.GetAwaiter().GetResult();
            }

            internal void Started() { ready.SetResult(true); }
        }

        public static void Run(string image, string[] args, string directory, ClusterEvents events, FileStream lease) {
            RunCore(image, args, directory, events, lease, null);
        }

        static void RunCore(string image, string[] args, string directory, ClusterEvents events, FileStream lease, Overlap worker) {
            if (!Path.IsPathFullyQualified(image) || !Path.IsPathFullyQualified(directory) || directory.IndexOf('\0') >= 0)
                throw new ArgumentException("Cluster tool and working directory must use absolute paths");
            if (lease.Length != 0) throw new InvalidOperationException("Cluster runner lock contains an unresolved launch");
            var command = new StringBuilder();
            Argument(command, image);
            foreach (var arg in args) Argument(command, arg);
            var timer = Stopwatch.StartNew();
            var startup = new StartupInfoEx();
            var child = new ProcessInfo();
            IntPtr stdout = IntPtr.Zero, stderr = IntPtr.Zero;
            bool marked = false;
            Exception failure = null;
            IntPtr job = CreateJobObjectW(IntPtr.Zero, IntPtr.Zero);
            if (job == IntPtr.Zero) throw Native("Create private cluster job");
            try {
                // JOBOBJECT_EXTENDED_LIMIT_INFORMATION.BasicLimitInformation.LimitFlags
                var limits = new byte[IntPtr.Size == 8 ? 144 : 112];
                BitConverter.GetBytes(KillOnJobClose).CopyTo(limits, 16);
                if (!SetInformationJobObject(job, 9, limits, limits.Length))
                    throw Native("Enable cluster kill on job close");
                startup.Info.Input = CreateFileW("NUL", 0x80000000, 3, IntPtr.Zero, 3, 0x80, IntPtr.Zero);
                if (startup.Info.Input == new IntPtr(-1)) throw Native("Open cluster stdin");
                if (!CreatePipe(out stdout, out startup.Info.Output, IntPtr.Zero, 65536) ||
                    !CreatePipe(out stderr, out startup.Info.Error, IntPtr.Zero, 65536))
                    throw Native("Create cluster pipes");

                // Owner loss can release the exclusive file handle before Windows
                // finishes killing descendants. Persist refusal before launch.
                lease.Position = 0;
                byte[] marker = Encoding.UTF8.GetBytes($"ClusterJob owner-pid={Environment.ProcessId} started-utc={DateTime.UtcNow:O}\n");
                lease.Write(marker, 0, marker.Length);
                lease.Flush(true);
                marked = true;
                events.Check(timer.ElapsedMilliseconds);
                Launch(image, command, directory, job, ref startup, ref child);
                CloseStdio(ref startup.Info, ref failure);
                if (failure != null) throw failure;
                if (!IsProcessInJob(child.Process, job, out bool member)) throw Native("Query cluster job membership");
                if (!member || Exited(child.Process)) throw new InvalidOperationException("Missing live cluster job member");
                events.Check(timer.ElapsedMilliseconds);
                if (ResumeThread(child.Thread) != 1) throw Native("Resume cluster tool");
                worker?.Started();
                Monitor(job, child.Process, stdout, stderr, events, timer, worker);
            } catch (Exception error) {
                if (worker != null) worker.failed = true;
                failure = error;
            } finally {
                if (marked) {
                    try {
                        Retire(job, child.Process);
                        lease.SetLength(0);
                        lease.Flush(true);
                    } catch (Exception error) {
                        Record(ref failure, error);
                    }
                }
                CloseStdio(ref startup.Info, ref failure);
                Close(ref child.Thread, ref failure);
                Close(ref child.Process, ref failure);
                Close(ref stdout, ref failure);
                Close(ref stderr, ref failure);
                Close(ref job, ref failure);
            }
            if (failure != null) throw failure;
        }
    }
}
