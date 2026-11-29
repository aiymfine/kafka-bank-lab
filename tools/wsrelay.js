// wsrelay.js — Windows-side localhost bridge into WSL (VirtioProxy netns).
// WSL on this host cannot use NAT (Hyper-V WSL vswitch is Not Present), so
// Windows cannot reach listeners inside WSL directly. But WSL interop lets a
// Windows process be spawned per TCP connection with stdio piped into the
// distro via socat. This relay listens on Windows 127.0.0.1:<port> and pipes
// each client connection into `wsl.exe ... socat - TCP:<target>`.
// NOTE: docker's nftables DNAT rules fail to install in this WSL kernel, so
// IPv4 connections to published container ports hang; the docker-proxy IPv6
// listeners work — container ports are reached via ip6-localhost (the ::1
// alias in /etc/hosts — a plain hostname avoids bracket/glob mangling across
// the wsl.exe->bash layers).
// Usage: node wsrelay.js 2375=127.0.0.1:23750,8001=ip6-localhost:8001
const net = require('net');
const { spawn } = require('child_process');
const WSL = 'C:\\Windows\\System32\\wsl.exe';
const DISTRO = 'Ubuntu-22.04';
const specs = (process.argv[2] || '2375=127.0.0.1:23750,8001=ip6-localhost:8001,8002=ip6-localhost:8002,8003=ip6-localhost:8003,8004=ip6-localhost:8004,8005=ip6-localhost:8005,8090=ip6-localhost:8090')
  .split(',').map(s => {
    const [listen, rest = ''] = s.split('=');
    const m = rest.match(/^\[([^\]]+)\]:(\d+)$/) || rest.match(/^([^:]+):(\d+)$/);
    return { listen: Number(listen), host: m ? m[1] : '127.0.0.1', port: m ? Number(m[2]) : Number(rest) };
  });

for (const { listen, host, port } of specs) {
  const server = net.createServer(client => {
    const child = spawn(WSL, ['-d', DISTRO, '-u', 'root', '--', 'socat', '-', `TCP:${host}:${port}`], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    client.pipe(child.stdin);
    child.stdout.pipe(client);
    child.stderr.on('data', d => process.stderr.write(`[${listen}] socat: ${d}`));
    const cleanup = () => { try { child.kill(); } catch {} try { client.destroy(); } catch {} };
    client.on('error', cleanup);
    client.on('close', () => { try { child.kill(); } catch {} });
    child.on('exit', () => { try { client.destroy(); } catch {} });
    child.on('error', cleanup);
  });
  server.listen(listen, '127.0.0.1', () => console.log(`[relay] 127.0.0.1:${listen} -> wsl [${host}]:${port}`));
  server.on('error', e => console.error(`[relay] FAILED port ${listen}: ${e.message}`));
}
console.log(`[relay] bridging ${specs.length} ports into ${DISTRO}`);
