const WebSocket = require("ws");
const mysql = require("mysql2");
const jwt = require("jsonwebtoken");
const http = require("http");
const fs = require("fs");
const path = require("path");

// =======================
// CONFIG
// =======================
const HTTP_HOST = "127.0.0.1";
const HTTP_PORT = 3000;
const SYMBOL = "volatility_10_1s";

// =======================
// STATE
// =======================
let price = 9400;
let sequence = 1;
const autoSessions = new Map();

// =======================
// MYSQL CONNECTION
// =======================
const db = mysql.createConnection({
    host: "localhost",
    user: "root",
    password: "",
    database: "trader engine"
});

const AUTH_SECRET = process.env.AUTH_SECRET || "change-this-secret";
const TOKEN_EXPIRES_IN = "1h";
const users = [
    {
        id: 1,
        email: "user@example.com",
        password: "password",
        username: "Trader"
    }
];

function loadUsersFromDB(callback) {
    db.query("SHOW TABLES LIKE 'users'", (err, result) => {
        if (err) {
            console.warn("Unable to check users table in database:", err.message);
            return callback();
        }

        if (!result || result.length === 0) {
            return callback();
        }

        db.query("SHOW COLUMNS FROM users LIKE 'username'", (err, columnResult) => {
            if (err) {
                console.warn("Unable to inspect users table columns:", err.message);
                return callback();
            }

            const hasUsername = columnResult && columnResult.length > 0;
            const selectQuery = hasUsername
                ? "SELECT id, email, password, username FROM users"
                : "SELECT id, email, password FROM users";

            db.query(selectQuery, (err, rows) => {
                if (err) {
                    console.warn("Unable to load users from database:", err.message);
                    return callback();
                }

                rows.forEach((row) => {
                    if (!users.some(user => user.email === row.email)) {
                        users.push({
                            id: row.id,
                            email: row.email,
                            password: row.password,
                            username: hasUsername ? row.username || row.email : row.email
                        });
                    }
                });

                console.log(`✅ Loaded ${rows.length} user(s) from the database.`);
                callback();
            });
        });
    });
}

function parseCookies(req) {
    const raw = req.headers.cookie || "";
    return raw.split(";").reduce((cookies, piece) => {
        const [key, value] = piece.split("=").map(part => part && part.trim());
        if (key && value) cookies[key] = decodeURIComponent(value);
        return cookies;
    }, {});
}

function getTokenFromRequest(req) {
    const authHeader = req.headers.authorization || "";
    if (authHeader.toLowerCase().startsWith("bearer ")) {
        return authHeader.slice(7).trim();
    }
    const cookies = parseCookies(req);
    return cookies.auth_token || null;
}

function verifyAuthToken(token) {
    try {
        return jwt.verify(token, AUTH_SECRET);
    } catch (e) {
        return null;
    }
}

function getUserFromRequest(req) {
    const token = getTokenFromRequest(req);
    if (!token) return null;
    const payload = verifyAuthToken(token);
    if (!payload || !payload.userId) return null;
    return users.find(user => user.id === payload.userId) || null;
}

function requireAuth(req, res) {
    const user = getUserFromRequest(req);
    if (!user) {
        res.statusCode = 401;
        res.setHeader('Content-Type', 'application/json');
        res.end(JSON.stringify({ error: 'Unauthorized' }));
        return null;
    }
    return user;
}

function buildAuthCookie(token) {
    return `auth_token=${encodeURIComponent(token)}; HttpOnly; Path=/; SameSite=Lax; Max-Age=3600`;
}

let wss;
let httpServer;

// =======================
// MEMORY BUFFER (last 150 ticks)
// =======================
const MAX_TICKS = 150;
const ticksBuffer = [];

// =======================
// DIGIT STATS
// =======================
const digitStats = Array(10).fill(0);
let totalDigits = 0;

// =======================
// OPEN TRADES TRACKER
// =======================
const openTrades = new Map(); // trade_id -> trade data

// =======================
// TIME FORMATTER
// =======================
function formatNairobiTime(timestamp) {
    return new Date(timestamp).toLocaleTimeString("en-KE", {
        timeZone: "Africa/Nairobi",
        hour12: false
    });
}

// =======================
// CREATE TICK
// =======================
function createTick(customTime = null) {

    const randomMove = (Math.random() - 0.5) * 1;

    price += randomMove;
    price = Number(price.toFixed(2));

    const lastDigit = Number(price.toString().slice(-1));

    digitStats[lastDigit]++;
    totalDigits++;

    const stats = {};

    for (let i = 0; i < 10; i++) {
        stats[i] = {
            count: digitStats[i],
            percentage: totalDigits
                ? Number(((digitStats[i] / totalDigits) * 100).toFixed(2))
                : 0
        };
    }

    const timestamp = customTime || Date.now();

    return {
        type: "price",
        data: {
            asset: SYMBOL,
            price,
            change: Number(randomMove.toFixed(4)),
            changePercent: Number(((randomMove / price) * 100).toFixed(4)),
            lastDigit,
            timestamp,
            timeString: formatNairobiTime(timestamp),
            sequence: sequence++,
            digitStats: stats
        }
    };
}

// =======================
// BROADCAST
// =======================
function broadcast(data) {
    const payload = JSON.stringify(data);

    wss.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(payload);
        }
    });
}

function repairTradeStatuses() {
    db.query(
        `UPDATE trades
         SET status = 'CLOSED'
         WHERE (status IS NULL OR status = '')
           AND exit_price IS NOT NULL`,
        (err, result) => {
            if (err) {
                console.error("DB repair error (trade status):", err.message);
                return;
            }
            if (result && result.affectedRows > 0) {
                console.log(`🔧 Repaired ${result.affectedRows} closed trade status rows`);
            }
        }
    );
}

// =======================
// GENERATE LIVE TICK
// =======================
function persistTick(tick, pruneOldest) {

    db.query(
        `INSERT INTO ticks 
            (symbol, price, change_value, change_percent, last_digit, timestamp, time_string, sequence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [
            SYMBOL,
            tick.price,
            tick.change,
            tick.changePercent,
            tick.lastDigit,
            tick.timestamp,
            tick.timeString,
            tick.sequence
        ],
        (err) => {
            if (err) {
                console.error("DB insert error:", err.message);
                return;
            }

            if (pruneOldest) {
                db.query(
                    `DELETE FROM ticks WHERE symbol = ? ORDER BY sequence ASC LIMIT 1`,
                    [SYMBOL],
                    (deleteErr) => {
                        if (deleteErr) {
                            console.error("DB prune error:", deleteErr.message);
                        }
                    }
                );
            }
        }
    );
}

function generateTick() {

    const tick = createTick();

    // store in memory buffer
    ticksBuffer.push(tick.data);

    const pruneOldest = ticksBuffer.length > MAX_TICKS;
    if (pruneOldest) {
        ticksBuffer.shift();
    }

    persistTick(tick.data, pruneOldest);
    broadcast(tick);

    // Check for expired trades
    checkExpiredTrades(tick.data);
}

// =======================
// CHECK EXPIRED TRADES
// =======================
function checkExpiredTrades(tickData) {
    const currentSequence = tickData.sequence;
    const currentPrice = tickData.price;
    const currentDigit = tickData.lastDigit;

    for (const [tradeId, trade] of openTrades.entries()) {
        const ticksPassed = currentSequence - trade.entry_tick_sequence;

        if (ticksPassed >= trade.expiry_id) {
            // Trade has expired
            const exitPrice = currentPrice;
            const exitDigit = currentDigit;
            const exitTickSequence = currentSequence;

            // Determine win/loss based on trade_type and exit_digit
            let won = false;
            const tradeTypeUpper = trade.trade_type.toUpperCase();

            if (tradeTypeUpper === "EVEN") {
                won = (exitDigit % 2 === 0);
            } else if (tradeTypeUpper === "ODD") {
                won = (exitDigit % 2 === 1);
            }

            // Calculate payout (95.2% return on win)
            const payout = won ? (trade.stake * 1.952).toFixed(2) : 0;

            // Update trade in database
            db.query(
                `UPDATE trades 
                SET exit_price = ?, exit_digit = ?, exit_tick_sequence = ?, 
                    status = 'CLOSED', payout = ?
                WHERE id = ?`,
                [exitPrice, exitDigit, exitTickSequence, payout, tradeId],
                (err) => {
                    if (err) {
                        console.error("DB update error (trade expiry):", err.message);
                        return;
                    }

                    // Remove from open trades
                    openTrades.delete(tradeId);

                    // Broadcast transaction update
                    broadcast({
                        type: "transaction_update",
                        data: {
                            id: tradeId,
                            user_id: trade.user_id,
                            symbol: trade.symbol,
                            expiry_id: trade.expiry_id,
                            trade_type: trade.trade_type,
                            stake: trade.stake,
                            entry_price: trade.entry_price,
                            entry_digit: trade.entry_digit,
                            entry_tick_sequence: trade.entry_tick_sequence,
                            status: "CLOSED",
                            exit_price: exitPrice,
                            exit_digit: exitDigit,
                            exit_tick_sequence: exitTickSequence,
                            payout: parseFloat(payout),
                            created_at: trade.created_at
                        }
                    });

                    console.log(`✅ Trade ${tradeId} closed: ${won ? 'WON' : 'LOST'}, Payout: ${payout}`);

                    const userAutoSession = autoSessions.get(trade.user_id);
                    if (trade.auto && userAutoSession && userAutoSession.enabled && trade.trade_type === userAutoSession.strategy) {
                        userAutoSession.waiting = false;

                        const profit = won ? parseFloat(payout) - trade.stake : -trade.stake;
                        userAutoSession.session_profit = Number((Number(userAutoSession.session_profit || 0) + profit).toFixed(2));
                        userAutoSession.trades_count = (userAutoSession.trades_count || 0) + 1;
                        if (won) {
                            userAutoSession.wins_count = (userAutoSession.wins_count || 0) + 1;
                            userAutoSession.current_stake = userAutoSession.base_stake;
                        } else {
                            userAutoSession.losses_count = (userAutoSession.losses_count || 0) + 1;
                            userAutoSession.current_stake = Math.max(userAutoSession.current_stake * userAutoSession.multiplier, userAutoSession.base_stake * userAutoSession.multiplier);
                        }

                        const reachedTargetProfit = Number(userAutoSession.target_profit || 0) > 0 && userAutoSession.session_profit >= Number(userAutoSession.target_profit || 0);
                        const reachedStopLoss = Number(userAutoSession.stop_loss || 0) > 0 && userAutoSession.session_profit <= -Math.abs(Number(userAutoSession.stop_loss || 0));

                        if (reachedTargetProfit || reachedStopLoss) {
                            const stopReason = reachedTargetProfit ? 'target_profit_reached' : 'target_loss_reached';
                            const sessionProfit = userAutoSession.session_profit;
                            const targetProfitValue = userAutoSession.target_profit;
                            const stopLossValue = userAutoSession.stop_loss;
                            const winsCount = userAutoSession.wins_count || 0;
                            const lossesCount = userAutoSession.losses_count || 0;

                            autoSessions.delete(trade.user_id);

                            const stopMessage = reachedTargetProfit
                                ? `Congratulations! Auto stopped because target profit was reached. Total profit: $${sessionProfit.toFixed(2)}`
                                : `Auto stopped because stop loss was reached. Total profit: $${sessionProfit.toFixed(2)}`;

                            console.log(`🛑 Auto stopped and cleared for user ${trade.user_id}: ${stopReason}, session_profit=${sessionProfit.toFixed(2)}`);

                            broadcast({
                                type: "auto_message",
                                data: {
                                    user_id: trade.user_id,
                                    enabled: false,
                                    message: stopMessage,
                                    reason: stopReason,
                                    total_profit: sessionProfit,
                                    session_profit: sessionProfit,
                                    wins: winsCount,
                                    losses: lossesCount,
                                    wins_count: winsCount,
                                    losses_count: lossesCount,
                                    target_profit: targetProfitValue,
                                    stop_loss: stopLossValue
                                }
                            });
                        } else {
                            const winsCount = userAutoSession.wins_count || 0;
                            const lossesCount = userAutoSession.losses_count || 0;
                            const sessionProfit = userAutoSession.session_profit || 0;
                            autoSessions.set(trade.user_id, userAutoSession);
                            console.log(`🔁 Auto continuing ${userAutoSession.strategy} with stake ${userAutoSession.current_stake.toFixed(2)}`);

                            broadcast({
                                type: "auto_message",
                                data: {
                                    user_id: trade.user_id,
                                    enabled: true,
                                    message: `Auto continues ${userAutoSession.strategy} · W${winsCount} L${lossesCount} · PNL $${sessionProfit.toFixed(2)}`,
                                    total_profit: sessionProfit,
                                    session_profit: sessionProfit,
                                    wins: winsCount,
                                    losses: lossesCount,
                                    wins_count: winsCount,
                                    losses_count: lossesCount,
                                    target_profit: userAutoSession.target_profit,
                                    stop_loss: userAutoSession.stop_loss,
                                    strategy: userAutoSession.strategy
                                }
                            });

                            setTimeout(() => {
                                const nextSession = autoSessions.get(trade.user_id);
                                if (nextSession && nextSession.enabled && !nextSession.waiting) {
                                    executeAutoTrade(trade.user_id);
                                }
                            }, 1200);
                        }
                    }
                }
            );
        }
    }
}

function sendAutoStatus(response, status) {
    response.setHeader('Content-Type', 'application/json');
    response.end(JSON.stringify(status));
}

function executeAutoTrade(userId) {
    const session = autoSessions.get(userId);
    if (!session || !session.enabled || session.waiting) {
        return;
    }

    const stake = Number(session.current_stake.toFixed(2));
    if (stake <= 0) {
        session.current_stake = session.base_stake;
        autoSessions.set(userId, session);
        return;
    }

    session.waiting = true;
    autoSessions.set(userId, session);
    const lastDigit = Number(price.toString().slice(-1));

    db.query(
        `INSERT INTO trades
                        (
                            user_id,
                            symbol,
                            expiry_id,
                            trade_type,
                            stake,
                            entry_price,
                            entry_digit,
                            entry_tick_sequence,
                            status,
                            created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())`,
        [
            session.user_id,
            SYMBOL,
            1,
            session.strategy,
            stake,
            price,
            lastDigit,
            sequence,
            "OPEN"
        ],
        (err, result) => {
            if (err) {
                console.error("DB insert error (auto trade):", err.message);
                session.waiting = false;
                autoSessions.set(userId, session);
                return;
            }

            const tradeId = result.insertId;
            session.last_trade_id = tradeId;
            autoSessions.set(userId, session);

            const tradePayload = {
                id: tradeId,
                user_id: session.user_id,
                symbol: SYMBOL,
                expiry_id: 1,
                trade_type: session.strategy,
                stake,
                entry_price: price,
                entry_digit: lastDigit,
                entry_tick_sequence: sequence,
                status: "OPEN",
                created_at: new Date().toISOString()
            };

            openTrades.set(tradeId, {
                ...tradePayload,
                created_at: new Date(),
                auto: true
            });

            broadcast({
                type: "trade_insert",
                data: tradePayload
            });

            console.log(`🤖 Auto trade inserted: ${tradeId} ${session.tradeType} $${stake.toFixed(2)}`);
        }
    );
}

function startAutoTrading(tradeType, stake, userId = 1, targetProfit = 0, stopLoss = 0, multiplier = 2) {
    autoSessions.set(userId, {
        user_id: userId,
        symbol: SYMBOL,
        mode: 'AUTO',
        is_active: 1,
        strategy: tradeType,
        tradeType,
        base_stake: stake,
        current_stake: stake,
        target_profit: Number(targetProfit) || 0,
        stop_loss: Number(stopLoss) || 0,
        multiplier: Number(multiplier) >= 1 ? Number(multiplier) : 2,
        raw_payload: {
            action: 'START',
            trade_type: tradeType,
            stake: stake,
            target_profit: Number(targetProfit) || 0,
            stop_loss: Number(stopLoss) || 0,
            multiplier: Number(multiplier) >= 1 ? Number(multiplier) : 2
        },
        session_profit: 0,
        trades_count: 0,
        wins_count: 0,
        losses_count: 0,
        stop_reason: null,
        last_trade_id: null,
        waiting: false,
        enabled: true,
        created_at: new Date().toISOString()
    });
    executeAutoTrade(userId);
}

function stopAutoTrading(userId) {
    const session = autoSessions.get(userId);
    if (session) {
        session.is_active = 0;
        session.enabled = false;
        session.waiting = false;
        autoSessions.set(userId, session);
    }
}

// =======================
// SEND HISTORY ON CONNECT
// =======================
function handleConnection(ws) {

    console.log("📡 Client connected");

    ws.send(JSON.stringify({
        type: "history",
        data: ticksBuffer
    }));
}

// =======================
// START SERVER
// =======================
function createStaticHandler(root) {
    function setCorsHeaders(response) {
        response.setHeader('Access-Control-Allow-Origin', '*');
        response.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
        response.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
    }

    return function (req, res) {
        const requestUrl = new URL(req.url, `http://${HTTP_HOST}:${HTTP_PORT}`);
        let reqPath = decodeURIComponent(requestUrl.pathname);
        const statusFilter = (requestUrl.searchParams.get('status') || '').toUpperCase();

        if (req.method === 'OPTIONS' && reqPath.startsWith('/api/')) {
            setCorsHeaders(res);
            res.statusCode = 204;
            res.end();
            return;
        }

        if (reqPath === '/' || reqPath === '/login') {
            const existingUser = getUserFromRequest(req);
            if (existingUser) {
                res.statusCode = 302;
                res.setHeader('Location', '/dashboard');
                res.end();
                return;
            }
            const filePath = path.join(root, '/login.html');
            fs.stat(filePath, (err, stats) => {
                if (err || !stats.isFile()) {
                    res.statusCode = 404;
                    res.setHeader('Content-Type', 'text/plain');
                    res.end('Login page not found');
                    return;
                }
                res.setHeader('Content-Type', 'text/html');
                fs.createReadStream(filePath).pipe(res);
            });
            return;
        }

        if (reqPath === '/dashboard' || reqPath === '/index.html') {
            const user = getUserFromRequest(req);
            if (!user) {
                res.statusCode = 302;
                res.setHeader('Location', '/');
                res.end();
                return;
            }
            reqPath = '/index.html';
        }

        if (reqPath === '/api/auth/login' && req.method === 'POST') {
            setCorsHeaders(res);
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const payload = JSON.parse(body);
                    const email = String(payload.email || '').trim();
                    const password = String(payload.password || '').trim();

                    console.log(`🔐 Login attempt for: ${email}`);
                    console.log(`📦 Payload email=${JSON.stringify(email)}, passwordLength=${password.length}`);
                    console.log(`👥 Known emails: ${users.map(u => u.email).join(', ')}`);

                    const user = users.find(u => u.email === email && u.password === password);
                    if (!user) {
                        const byEmail = users.find(u => u.email === email);
                        console.warn(`❌ Invalid login credentials for: ${email}. userByEmail=${!!byEmail}, userCount=${users.length}`);
                        if (byEmail) {
                            console.warn(`    expectedPassword=${JSON.stringify(byEmail.password)}, passwordLength=${password.length}`);
                        }
                        res.statusCode = 401;
                        res.setHeader('Content-Type', 'application/json');
                        res.end(JSON.stringify({ error: 'Invalid credentials' }));
                        return;
                    }

                    const token = jwt.sign({ userId: user.id, email: user.email }, AUTH_SECRET, { expiresIn: TOKEN_EXPIRES_IN });
                    res.setHeader('Set-Cookie', buildAuthCookie(token));
                    res.setHeader('Content-Type', 'application/json');
                    res.end(JSON.stringify({ success: true, user: { id: user.id, email: user.email, username: user.username } }));
                } catch (e) {
                    console.error('Login parse error:', e.message, 'body=', body);
                    res.statusCode = 400;
                    res.setHeader('Content-Type', 'application/json');
                    res.end(JSON.stringify({ error: 'Invalid JSON payload' }));
                }
            });
            return;
        }

        if (reqPath === '/api/auth/me' && req.method === 'GET') {
            setCorsHeaders(res);
            const user = requireAuth(req, res);
            if (!user) return;
            res.setHeader('Content-Type', 'application/json');
            res.end(JSON.stringify({ user: { id: user.id, email: user.email, username: user.username } }));
            return;
        }

        if (reqPath === '/api/auth/logout' && req.method === 'POST') {
            setCorsHeaders(res);
            res.setHeader('Set-Cookie', 'auth_token=; HttpOnly; Path=/; SameSite=Lax; Max-Age=0');
            res.setHeader('Content-Type', 'application/json');
            res.end(JSON.stringify({ success: true }));
            return;
        }

        // API endpoint for duration types
        if (reqPath === "/api/duration-types") {
            setCorsHeaders(res);
            db.query(
                `SELECT id, name, code, description FROM duration_types ORDER BY id`,
                (err, results) => {
                    if (err) {
                        console.error("DB query error:", err.message);
                        res.statusCode = 500;
                        res.setHeader('Content-Type', 'application/json');
                        res.end(JSON.stringify({ error: "Database error" }));
                        return;
                    }
                    res.setHeader('Content-Type', 'application/json');
                    res.end(JSON.stringify(results));
                }
            );
            return;
        }

        // API endpoint for fetching trades, including closed trades
        if (reqPath === "/api/trades" && req.method === "GET") {
            setCorsHeaders(res);
            const user = requireAuth(req, res);
            if (!user) return;
            let sql = `SELECT id, user_id, symbol, expiry_id, trade_type, stake, entry_price, entry_digit, entry_tick_sequence, exit_price, exit_digit, exit_tick_sequence, payout, status, created_at FROM trades`;
            const params = [];
            const conditions = [`user_id = ?`];
            params.push(user.id);

            if (statusFilter) {
                if (statusFilter === 'CLOSED') {
                    conditions.push(`(status = ? OR status = '' OR status IS NULL)`);
                } else {
                    conditions.push(`status = ?`);
                }
                params.push(statusFilter);
            }

            if (conditions.length) {
                sql += ` WHERE ${conditions.join(' AND ')}`;
            }

            sql += ` ORDER BY created_at DESC LIMIT 200`;

            db.query(sql, params, (err, results) => {
                if (err) {
                    console.error("DB query error (trades):", err.message);
                    res.statusCode = 500;
                    res.setHeader('Content-Type', 'application/json');
                    res.end(JSON.stringify({ error: "Database error" }));
                    return;
                }
                res.setHeader('Content-Type', 'application/json');
                res.end(JSON.stringify(results));
            });
            return;
        }
                // =======================
        // API: CREATE TRADE (ADD ONLY)
        // =======================
        if (reqPath === "/api/trades" && req.method === "POST") {
            setCorsHeaders(res);
            const user = requireAuth(req, res);
            if (!user) return;
            let body = "";

            req.on("data", chunk => body += chunk);

            req.on("end", () => {
                console.log(`[${req.method}] ${reqPath} raw body:`, body);
                try {
                    const trade = JSON.parse(body);

                    console.log("Received trade request:", trade);

                    const lastDigit = Number(price.toString().slice(-1));

                    console.log("Inserting trade with values:", {
                        user_id: trade.user_id || null,
                        symbol: SYMBOL,
                        expiry_id: trade.expiry_id,
                        trade_type: trade.trade_type,
                        stake: trade.stake,
                        entry_price: price,
                        entry_digit: lastDigit,
                        entry_tick_sequence: sequence,
                        status: "OPEN"
                    });

                    db.query(
                        `INSERT INTO trades
                        (
                            user_id,
                            symbol,
                            expiry_id,
                            trade_type,
                            stake,
                            entry_price,
                            entry_digit,
                            entry_tick_sequence,
                            status,
                            created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())`,
                        [
                            user.id,
                            SYMBOL,
                            trade.expiry_id,
                            trade.trade_type,
                            trade.stake,
                            price,
                            lastDigit,
                            sequence,
                            "OPEN"
                        ],
                        (err, result) => {
                            if (err) {
                                console.error("DB insert error (trades):", err.message);
                                console.error("Full error:", err);
                                res.statusCode = 500;
                                res.setHeader('Content-Type', 'application/json');
                                res.end(JSON.stringify({ error: "Database error: " + err.message }));
                                return;
                            }

                            const tradeId = result.insertId;
                            console.log("Trade inserted successfully with ID:", tradeId);

                            const tradePayload = {
                                id: tradeId,
                                user_id: user.id,
                                symbol: SYMBOL,
                                expiry_id: trade.expiry_id,
                                trade_type: trade.trade_type,
                                stake: trade.stake,
                                entry_price: price,
                                entry_digit: lastDigit,
                                entry_tick_sequence: sequence,
                                status: "OPEN",
                                created_at: new Date().toISOString()
                            };

                            // Track open trade in memory
                            openTrades.set(tradeId, {
                                ...tradePayload,
                                created_at: new Date()
                            });

                            console.log("Trade tracked in openTrades map");

                            // Broadcast the new trade insert event so clients can show it in the notice board
                            broadcast({
                                type: "trade_insert",
                                data: tradePayload
                            });

                            res.setHeader('Content-Type', 'application/json');
                            res.end(JSON.stringify({
                                success: true,
                                trade_id: tradeId
                            }));
                        }
                    );

                } catch (e) {
                    console.error("JSON parse error:", e.message);
                    console.error("Received body:", body);
                    res.statusCode = 400;
                    res.setHeader('Content-Type', 'application/json');
                    res.end(JSON.stringify({ error: "Invalid JSON: " + e.message }));
                }
            });

            return;
        }

        if (reqPath === "/api/auto") {
            setCorsHeaders(res);
            const user = requireAuth(req, res);
            if (!user) return;

            if (req.method === 'GET') {
                const session = autoSessions.get(user.id) || null;
                const normalizedSession = session ? {
                    ...session,
                    wins: session.wins_count || 0,
                    losses: session.losses_count || 0
                } : null;
                return sendAutoStatus(res, {
                    enabled: !!(session && session.enabled),
                    session: normalizedSession
                });
            }

            if (req.method === "POST") {
                let body = "";
                req.on("data", chunk => body += chunk);
                req.on("end", () => {
                    console.log(`[${req.method}] ${reqPath} raw body:`, body);
                    try {
                        const payload = JSON.parse(body);
                        const action = String(payload.action || '').toUpperCase();
                        if (action === 'START') {
                            const tradeType = String(payload.trade_type || '').toUpperCase();
                            const stake = Number(payload.stake || 0);
                            const targetProfit = Number(payload.target_profit || 0);
                            const stopLoss = Number(payload.stop_loss || 0);
                            const multiplier = Number(payload.multiplier || 2);
                            if (!['EVEN', 'ODD'].includes(tradeType) || stake <= 0 || targetProfit <= 0 || stopLoss <= 0 || multiplier < 1) {
                                res.statusCode = 400;
                                return sendAutoStatus(res, { enabled: false, error: 'Invalid auto start payload' });
                            }
                            startAutoTrading(tradeType, stake, user.id, targetProfit, stopLoss, multiplier);
                            const session = autoSessions.get(user.id) || null;
                            const normalizedSession = session ? {
                                ...session,
                                wins: session.wins_count || 0,
                                losses: session.losses_count || 0
                            } : null;
                            return sendAutoStatus(res, {
                                enabled: true,
                                trade_type: tradeType,
                                stake: stake.toFixed(2),
                                session: normalizedSession
                            });
                        }
                        if (action === 'STOP') {
                            stopAutoTrading(user.id);
                            const session = autoSessions.get(user.id) || null;
                            const normalizedSession = session ? {
                                ...session,
                                wins: session.wins_count || 0,
                                losses: session.losses_count || 0
                            } : null;
                            return sendAutoStatus(res, { enabled: false, session: normalizedSession });
                        }
                        res.statusCode = 400;
                        return sendAutoStatus(res, { enabled: false, error: 'Invalid auto action' });
                    } catch (e) {
                        res.statusCode = 400;
                        return sendAutoStatus(res, { enabled: false, error: 'Invalid JSON: ' + e.message });
                    }
                });
                return;
            }

            res.statusCode = 405;
            res.setHeader('Allow', 'GET, POST, OPTIONS');
            return sendAutoStatus(res, { enabled: false, error: 'Method not allowed' });
        }

        const safePath = reqPath === '/' ? '/index.html' : reqPath;
        const filePath = path.join(root, safePath);
        const ext = path.extname(filePath).toLowerCase();
        const mimeTypes = {
            '.html': 'text/html',
            '.css': 'text/css',
            '.js': 'application/javascript',
            '.json': 'application/json',
            '.png': 'image/png',
            '.jpg': 'image/jpeg',
            '.jpeg': 'image/jpeg',
            '.gif': 'image/gif',
            '.svg': 'image/svg+xml',
            '.wasm': 'application/wasm',
            '.mp3': 'audio/mpeg',
            '.ico': 'image/x-icon'
        };

        fs.stat(filePath, (err, stats) => {
            if (err || !stats.isFile()) {
                res.statusCode = 404;
                res.setHeader('Content-Type', 'text/plain');
                res.end('Not found');
                return;
            }

            res.setHeader('Content-Type', mimeTypes[ext] || 'application/octet-stream');
            const stream = fs.createReadStream(filePath);
            stream.pipe(res);
        });
    };
}

function startServer() {
    const projectRoot = path.join(__dirname, '..');

    httpServer = http.createServer(createStaticHandler(projectRoot));

    wss = new WebSocket.Server({ server: httpServer });

    wss.on("connection", handleConnection);

    repairTradeStatuses();

    httpServer.listen(HTTP_PORT, HTTP_HOST, () => {
        console.log(`🚀 HTTP running on http://${HTTP_HOST}:${HTTP_PORT}/`);
        console.log(`🚀 WS running on ws://${HTTP_HOST}:${HTTP_PORT}`);
    });

    setInterval(generateTick, 1000);

    console.log("📈 Live market started...");
}

// =======================
// HELPERS
// =======================
function loadRowsIntoBuffer(rows) {
    ticksBuffer.length = 0;
    digitStats.fill(0);
    totalDigits = 0;

    rows.forEach((r) => {
        const tick = {
            asset: SYMBOL,
            price: Number(r.price),
            change: Number(r.change_value),
            changePercent: Number(r.change_percent),
            lastDigit: Number(r.last_digit),
            timestamp: Number(r.timestamp),
            timeString: r.time_string,
            sequence: Number(r.sequence)
        };

        ticksBuffer.push(tick);
        digitStats[tick.lastDigit]++;
        totalDigits++;
    });

    if (ticksBuffer.length) {
        const latest = ticksBuffer[ticksBuffer.length - 1];
        price = latest.price;
        sequence = latest.sequence + 1;
    }
}

function seedAndInsertTicks(amount, startTimestamp) {

    console.log("⏳ Initializing chart...");

    let baseTime = startTimestamp;

    for (let i = 0; i < amount; i++) {

        const tick = createTick(baseTime + (i * 1000));

        ticksBuffer.push(tick.data);

        db.query(
            `INSERT INTO ticks 
            (symbol, price, change_value, change_percent, last_digit, timestamp, time_string, sequence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
            [
                SYMBOL,
                tick.data.price,
                tick.data.change,
                tick.data.changePercent,
                tick.data.lastDigit,
                tick.data.timestamp,
                tick.data.timeString,
                tick.data.sequence
            ],
            (err) => {
                if (err) console.error("DB insert error:", err.message);
            }
        );
    }

    console.log(`✅ Seeded ${amount} ticks`);

    startServer();
}

// =======================
// INIT FROM DB
// =======================
function initFromDB() {

    db.query(
        `SELECT COUNT(*) AS count FROM ticks WHERE symbol = ?`,
        [SYMBOL],
        (err, result) => {

            if (err) {
                console.error("DB error:", err.message);
                process.exit(1);
            }

            const count = Number(result[0].count);

            db.query(
                `SELECT * FROM ticks WHERE symbol = ? ORDER BY sequence ASC`,
                [SYMBOL],
                (err, rows) => {

                    if (err) {
                        console.error(err.message);
                        process.exit(1);
                    }

                    if (rows.length) {
                        loadRowsIntoBuffer(rows.slice(-MAX_TICKS));
                    }

                    if (count > MAX_TICKS) {
                        const excess = count - MAX_TICKS;
                        db.query(
                            `DELETE FROM ticks WHERE symbol = ? ORDER BY sequence ASC LIMIT ${excess}`,
                            [SYMBOL],
                            (err) => {
                                if (err) {
                                    console.error("DB prune error:", err.message);
                                    process.exit(1);
                                }

                                console.log(`✅ Pruned ${excess} old ticks to maintain ${MAX_TICKS} rows`);
                                startServer();
                            }
                        );
                    } else if (count >= MAX_TICKS) {
                        startServer();
                    } else {
                        const lastTimestamp = ticksBuffer.length
                            ? ticksBuffer[ticksBuffer.length - 1].timestamp + 1000
                            : Date.now() - (MAX_TICKS * 1000);

                        seedAndInsertTicks(MAX_TICKS - count, lastTimestamp);
                    }
                }
            );
        }
    );
}

// =======================
// CONNECT DB FIRST
// =======================
db.connect((err) => {

    if (err) {
        console.error("❌ MySQL connection failed:", err.message);
        process.exit(1);
    }

    console.log("✅ Connected to MySQL (trader engine)");

    loadUsersFromDB(initFromDB);
});