using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;

namespace ProxyMonitorHelper
{
    internal static class Program
    {
        private const int AF_INET = 2;
        private const int TCP_TABLE_OWNER_PID_ALL = 5;
        private const uint MIB_TCP_STATE_ESTAB = 5;

        [StructLayout(LayoutKind.Sequential)]
        private struct MIB_TCPROW_OWNER_PID
        {
            public uint state;
            public uint localAddr;
            [MarshalAs(UnmanagedType.ByValArray, SizeConst = 4)]
            public byte[] localPort;
            public uint remoteAddr;
            [MarshalAs(UnmanagedType.ByValArray, SizeConst = 4)]
            public byte[] remotePort;
            public int owningPid;
        }

        [DllImport("iphlpapi.dll", SetLastError = true)]
        private static extern uint GetExtendedTcpTable(
            IntPtr pTcpTable,
            ref int dwOutBufLen,
            bool sort,
            int ipVersion,
            int tblClass,
            uint reserved);

        private static readonly string[] VirtualKeywords = new string[]
        {
            "loopback", "wintun", "wireguard", "mihomo", "clash", "sing-tun", "singbox",
            "meta", "vethernet", "hyper-v", "wsl", "vmware", "virtualbox", "vbox",
            "zerotier", "tailscale", "radmin", "bluetooth", "npcap", "teredo",
            "isatap", "pseudo", "virtual", "miniport", "tap-windows", "openvpn", "tun"
        };

        private static volatile bool _running = true;
        private static readonly Dictionary<int, string> _pidNameCache = new Dictionary<int, string>();
        private static DateTime _lastPidCacheClear = DateTime.UtcNow;

        public static void Main(string[] args)
        {
            Console.OutputEncoding = Encoding.UTF8;

            HashSet<int> xrayPorts = new HashSet<int>();
            if (args != null && args.Length > 0 && !string.IsNullOrEmpty(args[0]))
            {
                string[] parts = args[0].Split(',');
                for (int i = 0; i < parts.Length; i++)
                {
                    int p;
                    if (int.TryParse(parts[i].Trim(), out p) && p > 0) xrayPorts.Add(p);
                }
            }
            if (xrayPorts.Count == 0)
            {
                xrayPorts.Add(10808);
                xrayPorts.Add(10809);
            }

            // Watch stdin EOF so helper terminates immediately if parent Node process exits
            Thread stdinWatcher = new Thread(delegate()
            {
                try
                {
                    while (Console.In.ReadLine() != null) { }
                }
                catch { }
                _running = false;
                Environment.Exit(0);
            });
            stdinWatcher.IsBackground = true;
            stdinWatcher.Start();

            int tick = 0;
            List<TcpEntry> lastDirectConns = new List<TcpEntry>();
            List<TcpEntry> lastXrayClients = new List<TcpEntry>();

            while (_running)
            {
                try
                {
                    List<string> adapters;
                    long totalSent;
                    long totalRecv;
                    SamplePhysicalNics(out adapters, out totalSent, out totalRecv);

                    // Refresh TCP connection table every 2 seconds (very lightweight)
                    if (tick % 2 == 0)
                    {
                        SampleTcpConnections(xrayPorts, out lastDirectConns, out lastXrayClients);
                    }
                    tick++;

                    string json = BuildJson(adapters, totalSent, totalRecv, lastDirectConns, lastXrayClients);
                    Console.WriteLine(json);
                    Console.Out.Flush();
                }
                catch
                {
                    // Never crash loop on transient OS query errors
                }

                Thread.Sleep(1000);
            }
        }

        private static bool IsPhysicalAdapter(NetworkInterface ni)
        {
            if (ni.OperationalStatus != OperationalStatus.Up) return false;
            if (ni.NetworkInterfaceType == NetworkInterfaceType.Loopback ||
                ni.NetworkInterfaceType == NetworkInterfaceType.Tunnel)
            {
                return false;
            }

            string combined = ((ni.Name ?? "") + " " + (ni.Description ?? "")).ToLowerInvariant();
            for (int i = 0; i < VirtualKeywords.Length; i++)
            {
                if (combined.Contains(VirtualKeywords[i])) return false;
            }
            return true;
        }

        private static void SamplePhysicalNics(out List<string> adapters, out long totalSent, out long totalRecv)
        {
            adapters = new List<string>();
            totalSent = 0;
            totalRecv = 0;

            NetworkInterface[] all = NetworkInterface.GetAllNetworkInterfaces();
            for (int i = 0; i < all.Length; i++)
            {
                NetworkInterface ni = all[i];
                if (!IsPhysicalAdapter(ni)) continue;
                try
                {
                    IPv4InterfaceStatistics st = ni.GetIPv4Statistics();
                    totalSent += st.BytesSent;
                    totalRecv += st.BytesReceived;
                    adapters.Add(ni.Name);
                }
                catch { }
            }

            // Fallback: if strict filter matched nothing, include any non-loopback non-tunnel UP adapter with traffic
            if (adapters.Count == 0)
            {
                for (int i = 0; i < all.Length; i++)
                {
                    NetworkInterface ni = all[i];
                    if (ni.OperationalStatus != OperationalStatus.Up) continue;
                    if (ni.NetworkInterfaceType == NetworkInterfaceType.Loopback ||
                        ni.NetworkInterfaceType == NetworkInterfaceType.Tunnel) continue;
                    try
                    {
                        IPv4InterfaceStatistics st = ni.GetIPv4Statistics();
                        if (st.BytesSent + st.BytesReceived > 0)
                        {
                            totalSent += st.BytesSent;
                            totalRecv += st.BytesReceived;
                            adapters.Add(ni.Name);
                        }
                    }
                    catch { }
                }
            }
        }

        private class TcpEntry
        {
            public string Process;
            public string RemoteIp;
            public int RemotePort;
            public int LocalPort;
        }

        private static string GetProcessName(int pid)
        {
            if (pid <= 0) return "System";
            string cached;
            if (_pidNameCache.TryGetValue(pid, out cached)) return cached;

            string name = "pid:" + pid;
            try
            {
                using (Process p = Process.GetProcessById(pid))
                {
                    if (!string.IsNullOrEmpty(p.ProcessName))
                    {
                        name = p.ProcessName + ".exe";
                    }
                }
            }
            catch { }

            _pidNameCache[pid] = name;
            return name;
        }

        private static void SampleTcpConnections(HashSet<int> xrayPorts, out List<TcpEntry> directConns, out List<TcpEntry> xrayClients)
        {
            directConns = new List<TcpEntry>();
            xrayClients = new List<TcpEntry>();

            if ((DateTime.UtcNow - _lastPidCacheClear).TotalSeconds > 30)
            {
                _pidNameCache.Clear();
                _lastPidCacheClear = DateTime.UtcNow;
            }

            int buffSize = 0;
            GetExtendedTcpTable(IntPtr.Zero, ref buffSize, false, AF_INET, TCP_TABLE_OWNER_PID_ALL, 0);
            if (buffSize <= 0) return;

            IntPtr tcpTablePtr = Marshal.AllocHGlobal(buffSize);
            try
            {
                uint ret = GetExtendedTcpTable(tcpTablePtr, ref buffSize, false, AF_INET, TCP_TABLE_OWNER_PID_ALL, 0);
                if (ret != 0) return;

                int rowCount = Marshal.ReadInt32(tcpTablePtr);
                IntPtr rowPtr = new IntPtr(tcpTablePtr.ToInt64() + 4);
                int rowSize = Marshal.SizeOf(typeof(MIB_TCPROW_OWNER_PID));

                HashSet<string> directDedup = new HashSet<string>();
                HashSet<string> xrayDedup = new HashSet<string>();

                for (int i = 0; i < rowCount; i++)
                {
                    MIB_TCPROW_OWNER_PID row = (MIB_TCPROW_OWNER_PID)Marshal.PtrToStructure(rowPtr, typeof(MIB_TCPROW_OWNER_PID));
                    rowPtr = new IntPtr(rowPtr.ToInt64() + rowSize);

                    if (row.state != MIB_TCP_STATE_ESTAB) continue;

                    int localPort = (row.localPort[0] << 8) | row.localPort[1];
                    int remotePort = (row.remotePort[0] << 8) | row.remotePort[1];
                    string remoteIp = new IPAddress(row.remoteAddr).ToString();
                    string procName = GetProcessName(row.owningPid);
                    string procLower = procName.ToLowerInvariant();

                    if (remoteIp == "127.0.0.1")
                    {
                        if (xrayPorts.Contains(remotePort) &&
                            procLower != "sing-box.exe" && procLower != "xray.exe" && procLower != "v2rayn.exe")
                        {
                            string xKey = procLower + ":" + localPort + ":" + remotePort;
                            if (xrayDedup.Add(xKey) && xrayClients.Count < 40)
                            {
                                TcpEntry e = new TcpEntry();
                                e.Process = procName;
                                e.RemoteIp = remoteIp;
                                e.RemotePort = remotePort;
                                e.LocalPort = localPort;
                                xrayClients.Add(e);
                            }
                        }
                        continue;
                    }

                    if (remoteIp == "0.0.0.0") continue;

                    // Exclude proxy core processes themselves from direct connection listing
                    if (procLower == "verge-mihomo.exe" || procLower == "mihomo.exe" ||
                        procLower == "clash.exe" || procLower == "sing-box.exe" ||
                        procLower == "xray.exe" || procLower == "v2ray.exe")
                    {
                        continue;
                    }

                    string dKey = procLower + "|" + remoteIp + ":" + remotePort;
                    if (directDedup.Add(dKey) && directConns.Count < 80)
                    {
                        TcpEntry e = new TcpEntry();
                        e.Process = procName;
                        e.RemoteIp = remoteIp;
                        e.RemotePort = remotePort;
                        e.LocalPort = localPort;
                        directConns.Add(e);
                    }
                }
            }
            finally
            {
                Marshal.FreeHGlobal(tcpTablePtr);
            }
        }

        private static string Esc(string s)
        {
            if (string.IsNullOrEmpty(s)) return "";
            return s.Replace("\\", "\\\\").Replace("\"", "\\\"");
        }

        private static string BuildJson(List<string> adapters, long sent, long recv, List<TcpEntry> directConns, List<TcpEntry> xrayClients)
        {
            StringBuilder sb = new StringBuilder(1024);
            sb.Append("{\"sent\":");
            sb.Append(sent);
            sb.Append(",\"recv\":");
            sb.Append(recv);
            sb.Append(",\"adapters\":[");
            for (int i = 0; i < adapters.Count; i++)
            {
                if (i > 0) sb.Append(',');
                sb.Append('"').Append(Esc(adapters[i])).Append('"');
            }
            sb.Append("],\"directConns\":[");
            for (int i = 0; i < directConns.Count; i++)
            {
                if (i > 0) sb.Append(',');
                TcpEntry e = directConns[i];
                sb.Append("{\"process\":\"").Append(Esc(e.Process))
                  .Append("\",\"remoteIp\":\"").Append(Esc(e.RemoteIp))
                  .Append("\",\"remotePort\":").Append(e.RemotePort)
                  .Append(",\"localPort\":").Append(e.LocalPort).Append('}');
            }
            sb.Append("],\"xrayClients\":[");
            for (int i = 0; i < xrayClients.Count; i++)
            {
                if (i > 0) sb.Append(',');
                TcpEntry e = xrayClients[i];
                sb.Append("{\"process\":\"").Append(Esc(e.Process))
                  .Append("\",\"remotePort\":").Append(e.RemotePort)
                  .Append(",\"localPort\":").Append(e.LocalPort).Append('}');
            }
            sb.Append("]}");
            return sb.ToString();
        }
    }
}
