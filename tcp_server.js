/**
 * MatrixOS — HDMI Matrix Switcher TCP Backend
 * Full two-way communication:
 *   Browser <--WebSocket--> Node.js <--TCP--> Xilica QR1 Lua
 *
 * How it works:
 *   1. Browser connects to Node.js via WebSocket (ws://localhost:3000)
 *   2. Browser sends commands via HTTP POST /api/switch-sequence
 *   3. Node.js opens TCP to QR1, sends DISP_PAGE / HDMI_PAGE / SWITCH:1
 *   4. Lua receives bytes, fires matrix cmd, sends ACK bytes back
 *   5. Node.js receives ACK on TCP socket, pushes to all browsers via WebSocket
 *   6. Browser UI updates instantly — no polling needed
 */

const express    = require('express');
const net        = require('net');
const cors       = require('cors');
const bodyParser = require('body-parser');
const path       = require('path');
const http       = require('http');
const { WebSocketServer } = require('ws');

const app        = express();
const httpServer = http.createServer(app);
const wss        = new WebSocketServer({ server: httpServer });
const PORT       = process.env.PORT || 3000;

app.use(cors());
app.use(bodyParser.json());
app.use(express.static(path.join(__dirname, 'public')));

const connectionHistory = [];
const MAX_HISTORY = 50;

// ─────────────────────────────────────────────────────────────
//  WebSocket — broadcast feedback from QR1 to all browsers
// ─────────────────────────────────────────────────────────────
function broadcast(data) {
    const msg = JSON.stringify(data);
    wss.clients.forEach(client => {
        if (client.readyState === 1) { // 1 = OPEN
            client.send(msg);
        }
    });
}

wss.on('connection', (ws, req) => {
    console.log('[WS] Browser connected');
    // Send current status on connect
    ws.send(JSON.stringify({ type: 'connected', message: 'WebSocket live' }));

    ws.on('close', () => console.log('[WS] Browser disconnected'));
    ws.on('error', (err) => console.error('[WS] Error:', err.message));
});

// ─────────────────────────────────────────────────────────────
//  Single TCP command (used for OUT/IN button individual sends)
// ─────────────────────────────────────────────────────────────
app.post('/api/tcp-command', (req, res) => {
    const { host, port, command, timeout } = req.body;

    if (!host || !port || !command) {
        return res.status(400).json({ success: false, error: 'Missing host, port, or command' });
    }

    const client = new net.Socket();
    let responseData  = '';
    let commandSent   = false;
    let connectFailed = false;

    const connectWatchdog = setTimeout(() => {
        if (!commandSent) { connectFailed = true; client.destroy(); }
    }, timeout || 5000);

    client.connect(port, host, () => {
        client.write(command, (err) => {
            if (err) { console.error('[✗] Write error:', err.message); return; }
            commandSent = true;
            clearTimeout(connectWatchdog);
            console.log(`[→] Sent: ${command.trim().replace(/\r/g, '\\r')}`);
        });

        const replyTimer = setTimeout(() => client.end(), 1500);

        client.on('data', (data) => {
            clearTimeout(replyTimer);
            responseData += data.toString();
            console.log(`[←] Response: ${responseData}`);
            // Push any QR1 response to browsers via WebSocket
            broadcast({ type: 'ack', raw: responseData.trim(), source: 'tcp-command' });
            client.end();
        });
    });

    client.on('error', (err) => {
        clearTimeout(connectWatchdog);
        logConn(host, port, command.trim(), 'ERROR', err.message);
        if (!res.headersSent) res.status(500).json({ success: false, error: err.message });
    });

    client.on('close', () => {
        clearTimeout(connectWatchdog);
        const status = commandSent ? 'SUCCESS' : (connectFailed ? 'TIMEOUT' : 'ERROR');
        logConn(host, port, command.trim(), status, null);
        if (!res.headersSent) {
            if (commandSent) {
                res.json({ success: true, command: command.trim(), response: responseData || 'OK' });
            } else {
                res.status(504).json({ success: false, error: 'Could not connect to device' });
            }
        }
    });
});

// ─────────────────────────────────────────────────────────────
//  Switch sequence — single TCP connection, 3 commands + listen
//  for ACK from Lua, then push to browser via WebSocket
// ─────────────────────────────────────────────────────────────
app.post('/api/switch-sequence', (req, res) => {
    const { host, port, dispPage, hdmiPage, delay } = req.body;
    const cmdDelay = delay || 120;

    if (!host || !port || !dispPage || !hdmiPage) {
        return res.status(400).json({ success: false, error: 'Missing host, port, dispPage, or hdmiPage' });
    }

    const client  = new net.Socket();
    const cmdLog  = [];
    let done      = false;
    let ackBuffer = '';

    function finish(success, error) {
        if (done) return;
        done = true;
        client.destroy();
        if (success) {
            res.json({ success: true, log: cmdLog, timestamp: new Date().toISOString() });
        } else {
            res.status(500).json({ success: false, error, log: cmdLog });
        }
    }

    // Collect ALL data from QR1 and push each ACK line to browsers
    client.on('data', (data) => {
        ackBuffer += data.toString();
        // Split on \r or \n — Lua sends \r terminated lines
        const lines = ackBuffer.split(/[\r\n]+/);
        ackBuffer   = lines.pop(); // keep incomplete last chunk

        lines.filter(l => l.trim()).forEach(line => {
            console.log(`[←] QR1 says: ${line}`);
            cmdLog.push(`[←] ${line}`);

            // Parse and broadcast structured feedback to all browsers
            if (line.startsWith('ACK:SWITCHED:')) {
                // ACK:SWITCHED:IN1:OUT2
                const m = line.match(/ACK:SWITCHED:IN(\d+):OUT(\d+)/);
                if (m) {
                    broadcast({
                        type:    'switch_confirmed',
                        inPort:  parseInt(m[1]),
                        outPort: parseInt(m[2]),
                        message: `Switch confirmed: IN${m[1]} → OUT${m[2]}`,
                        raw:     line
                    });
                }
            } else if (line.startsWith('ACK:DISP:')) {
                const n = line.match(/ACK:DISP:(\d+)/);
                if (n) broadcast({ type: 'disp_ack', page: parseInt(n[1]), raw: line });

            } else if (line.startsWith('ACK:HDMI:')) {
                const n = line.match(/ACK:HDMI:(\d+)/);
                if (n) broadcast({ type: 'hdmi_ack', page: parseInt(n[1]), raw: line });

            } else if (line.startsWith('ACK:ERROR:')) {
                broadcast({ type: 'error', message: line.replace('ACK:ERROR:', ''), raw: line });

            } else if (line.trim()) {
                // Unknown / raw response — still broadcast it
                broadcast({ type: 'raw', message: line.trim(), raw: line });
            }
        });
    });

    client.connect(port, host, () => {
        console.log(`[✓] Connected to ${host}:${port} for switch sequence`);

        const send = (cmd, label) => new Promise((resolve, reject) => {
            client.write(cmd, (err) => {
                if (err) return reject(err);
                cmdLog.push(`[→] ${label}`);
                console.log(`[→] ${label}`);
                resolve();
            });
        });
        const wait = (ms) => new Promise(r => setTimeout(r, ms));

        (async () => {
            try {
                await send(`DISP_PAGE:${dispPage}\r`, `DISP_PAGE:${dispPage}`);
                await wait(cmdDelay);
                await send(`HDMI_PAGE:${hdmiPage}\r`, `HDMI_PAGE:${hdmiPage}`);
                await wait(cmdDelay);
                await send(`SWITCH:1\r`, `SWITCH:1`);

                // Wait for Lua ACK (up to 2s) then close
                await wait(2000);
                finish(true, null);
            } catch (e) {
                finish(false, e.message);
            }
        })();
    });

    client.on('error', (err) => {
        console.error('[✗] Sequence error:', err.message);
        broadcast({ type: 'error', message: err.message });
        finish(false, err.message);
    });

    setTimeout(() => finish(false, 'Sequence timeout — check device IP/port'), 12000);
});

// ─────────────────────────────────────────────────────────────
//  Utility endpoints
// ─────────────────────────────────────────────────────────────
app.get('/api/history', (req, res) => {
    res.json({ total: connectionHistory.length, history: connectionHistory.slice(-20) });
});

app.post('/api/history/clear', (req, res) => {
    connectionHistory.length = 0;
    res.json({ success: true });
});

app.get('/api/health', (req, res) => {
    res.json({
        status:    'OK',
        uptime:    process.uptime(),
        wsClients: wss.clients.size,
        timestamp: new Date().toISOString()
    });
});

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.use((req, res) => res.status(404).json({ error: 'Not found' }));

// ─────────────────────────────────────────────────────────────
function logConn(host, port, command, status, error) {
    connectionHistory.push({ timestamp: new Date(), host, port, command, status, error });
    if (connectionHistory.length > MAX_HISTORY) connectionHistory.shift();
    console.log(`[LOG] ${status} — ${host}:${port} — ${command}`);
}

// ─────────────────────────────────────────────────────────────
//  Start (use httpServer not app.listen — WS needs same server)
// ─────────────────────────────────────────────────────────────
httpServer.listen(PORT, () => {
    console.log('\n╔══════════════════════════════════════════════════╗');
    console.log('║   MatrixOS — Two-way TCP + WebSocket Server      ║');
    console.log('╚══════════════════════════════════════════════════╝\n');
    console.log(`📡 HTTP:      http://localhost:${PORT}`);
    console.log(`🔌 WebSocket: ws://localhost:${PORT}`);
    console.log(`✅ Health:   http://localhost:${PORT}/api/health\n`);
});

process.on('SIGINT',  () => { console.log('\nShutdown'); process.exit(0); });
process.on('SIGTERM', () => { console.log('\nShutdown'); process.exit(0); });
process.on('uncaughtException',  (e) => console.error('Uncaught:', e));
process.on('unhandledRejection', (r) => console.error('Rejection:', r));

module.exports = app;
